/**
 * [BoxLang]
 *
 * Copyright [2023] [Ortus Solutions, Corp]
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package ortus.boxlang.modules.mail.schedulers;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import org.apache.commons.mail2.jakarta.Email;

import ortus.boxlang.modules.mail.util.MailKeys;
import ortus.boxlang.modules.mail.util.MailUtil;
import ortus.boxlang.runtime.BoxRuntime;
import ortus.boxlang.runtime.async.tasks.BaseScheduler;
import ortus.boxlang.runtime.async.tasks.ScheduledTask;
import ortus.boxlang.runtime.cache.providers.ICacheProvider;
import ortus.boxlang.runtime.cache.store.FileSystemStore;
import ortus.boxlang.runtime.cache.store.IObjectStore;
import ortus.boxlang.runtime.dynamic.casters.BooleanCaster;
import ortus.boxlang.runtime.dynamic.casters.DoubleCaster;
import ortus.boxlang.runtime.dynamic.casters.IntegerCaster;
import ortus.boxlang.runtime.dynamic.casters.LongCaster;
import ortus.boxlang.runtime.dynamic.casters.StructCaster;
import ortus.boxlang.runtime.logging.BoxLangLogger;
import ortus.boxlang.runtime.scopes.Key;
import ortus.boxlang.runtime.services.CacheService;
import ortus.boxlang.runtime.types.Array;
import ortus.boxlang.runtime.types.IStruct;
import ortus.boxlang.runtime.types.Struct;
import ortus.boxlang.runtime.util.FileSystemUtil;

public class SpoolScheduler extends BaseScheduler {

	static final Key					spoolCache				= MailKeys.mailUnsent;
	static final Key					bounceCache				= MailKeys.mailBounced;

	static final double					minuteToMilisMulitplier	= 60000d;

	private static final BoxRuntime		runtime					= BoxRuntime.getInstance();
	private static final IStruct		moduleSettings			= runtime.getModuleService().getModuleSettings( MailKeys._MODULE_NAME );

	private static final Boolean		logEnabled				= BooleanCaster.cast( moduleSettings.get( MailKeys.logEnabled ) );
	private static final BoxLangLogger	logger					= runtime.getLoggingService().getLogger( "MailSpool" );

	/**
	 * Minimum time between spool-cache rebuilds triggered by reconciliation.
	 */
	private static final long			RECONCILE_MIN_INTERVAL_MS	= 120_000L;

	/**
	 * Timestamp (ms epoch) of the last spool-cache rebuild.
	 */
	private static volatile long		lastRebuildTimestamp		= 0L;

	/**
	 * Default constructor
	 */
	public SpoolScheduler() {
		super( "SpoolScheduler" );
	}

	/**
	 * Declare the tasks for this scheduler
	 */
	@Override
	public void configure() {
		ensureSpoolCaches( runtime.getCacheService() );

		long spoolIntervalMillis = LongCaster.cast( DoubleCaster.cast( moduleSettings.get( MailKeys.spoolInterval ) ) * minuteToMilisMulitplier );

		task( "SpoolTask" )
		    .call( SpoolScheduler::processSpool )
		    .every( spoolIntervalMillis, TimeUnit.MILLISECONDS )
		    .setNoOverlaps( true )
		    .onFailure( SpoolScheduler::onSpoolFailure )
		    .onSuccess( SpoolScheduler::onSpoolProcessed );

	}

	/**
	 * Creates the spool and bounce caches if they are not already registered.
	 *
	 * @param cacheService the runtime cache service
	 */
	private static void ensureSpoolCaches( CacheService cacheService ) {
		if ( !cacheService.hasCache( spoolCache ) ) {
			cacheService.createCache( spoolCache, Key.boxCacheProvider, spoolCacheConfig() );
		}
		if ( !cacheService.hasCache( bounceCache ) ) {
			cacheService.createCache( bounceCache, Key.boxCacheProvider, bounceCacheConfig() );
		}
	}

	/**
	 * The object-store config for the spool cache.
	 */
	private static IStruct spoolCacheConfig() {
		return Struct.of(
		    Key.objectStore, MailKeys.fileSystemStore.getName(),
		    Key.directory, moduleSettings.getAsString( MailKeys.spoolDirectory ),
		    Key.defaultTimeout, IntegerCaster.cast( moduleSettings.get( MailKeys.spoolTimeout ) ),
		    Key.useLastAccessTimeouts, false,
		    Key.evictCount, 0
		);
	}

	/**
	 * The object-store config for the bounce cache.
	 */
	private static IStruct bounceCacheConfig() {
		return Struct.of(
		    Key.objectStore, MailKeys.fileSystemStore.getName(),
		    Key.directory, moduleSettings.getAsString( MailKeys.bounceDirectory ),
		    Key.defaultTimeout, IntegerCaster.cast( moduleSettings.get( MailKeys.bounceTimeout ) ),
		    Key.useLastAccessTimeouts, false,
		    Key.evictCount, 0
		);
	}

	/**
	 * Processess the spool according to the settings
	 *
	 * @return
	 */
	public static IStruct processSpool() {
		IStruct			result	= Struct.of(
		    MailKeys.messages, new Array(),
		    MailKeys.processed, 0,
		    MailKeys.failures, 0
		);

		ICacheProvider	cache	= runtime.getCacheService().getCache( spoolCache );
		ICacheProvider	bounced	= runtime.getCacheService().getCache( bounceCache );

		cache.getKeysStream()
		    .forEach( key -> {
			    try {
				    var attempt = cache.get( key );
				    if ( !attempt.isPresent() ) {
					    // The key is enumerated but can't be read back from the store.
					    // Leave it on disk; reconcileSpoolDirectory() will reclaim or log it.
					    return;
				    }
				    IStruct entryData = StructCaster.cast( attempt.get() );
				    try {
					    Email message;
					    IStruct entryAttributes	= entryData.getAsStruct( Key.attributes );
					    Array mailServers		= entryData.getAsArray( MailKeys.mailServers );
					    Boolean deleteAttachments = BooleanCaster.cast( entryAttributes.getOrDefault( MailKeys.remove, false ) );
					    String mimeAttach		= entryAttributes.getAsString( MailKeys.mimeAttach );

					    // Deserialize the email from cached data
					    IStruct messageData		= entryData.getAsStruct( Key.message );
					    message = MailUtil.emailFromSerializableStruct( messageData );

					    MailUtil.sendMessage( mailServers, entryAttributes, message );
					    if ( deleteAttachments && mimeAttach != null && FileSystemUtil.exists( mimeAttach ) ) {
						    FileSystemUtil.deleteFile( mimeAttach );
					    }
					    result.put( MailKeys.processed, result.getAsInteger( MailKeys.processed ) + 1 );
					    if ( logEnabled ) {
						    logger.atDebug().log( String.format(
						        "Message [%s] successfully sent",
						        key
						    ) );
					    }
				    } catch ( Exception e ) {
					    result.put( MailKeys.failures, result.getAsInteger( MailKeys.failures ) + 1 );
					    String exceptionMessage = String.format(
					        "An exception occurred while attempting to send an email with the identifier [%s]: %s, StackTrace: %s",
					        key,
					        e.getMessage(),
					        e.getStackTrace().toString()
					    );
					    result.getAsArray( MailKeys.messages )
					        .push(
					            exceptionMessage
					        );
					    entryData.put( Key.exception, exceptionMessage );
					    bounced.set( key, entryData );
					    logger.atError().log( String.format(
					        "Failed to send spooled message [%s]: %s",
					        key,
					        e.getMessage()
					    ) );
				    } finally {
					    cache.clear( key );
				    }
			    } catch ( Exception e ) {
				    // Reading back / deserializing this spool entry failed unexpectedly.
				    // Leave the file on disk and let reconciliation handle it, but never
				    // allow one bad entry to abort the drain of the rest.
				    String readFailure = String.format(
				        "Failed to read spooled message [%s]: %s",
				        key,
				        e.getMessage()
				    );
				    result.getAsArray( MailKeys.messages ).push( readFailure );
				    logger.atError().log( readFailure );
			    }
		    } );

		reconcileSpoolDirectory();

		return result;

	}

	/**
	 * Cross-checks the raw spool directory against the cache's own view.
	 *
	 * <p>
	 * In some cases a spooled entry is written to disk but the running
	 * {@code fileSystemStore} provider loses track of it, so the drain loop skips it
	 * every cycle. Rebuilding the spool cache (which mirrors a container restart)
	 * recreates a store that re-reads the directory and reclaims such entries.
	 * This rebuild is non-destructive: {@code CacheService#shutdownCache} and
	 * {@code FileSystemStore#shutdown()} do not delete spool files, so pending mail
	 * is never lost.
	 * </p>
	 */
	private static void reconcileSpoolDirectory() {
		try {
			ICacheProvider cache = runtime.getCacheService().getCache( spoolCache );
			IObjectStore store = cache.getObjectStore();
			if ( !( store instanceof FileSystemStore fileSystemStore ) ) {
				return;
			}

			Path directory = fileSystemStore.getDirectory();
			if ( directory == null || !Files.isDirectory( directory ) ) {
				return;
			}

			long		now		= System.currentTimeMillis();
			long		minAgeMs	= 30_000L;	// only treat entries older than 30s as stranded
			boolean		stranded	= false;

			try ( var paths = Files.list( directory ) ) {
				for ( Path entry : paths.filter( p -> p.getFileName().toString().endsWith( ".cache" ) ).toList() ) {
					try {
						if ( Files.getLastModifiedTime( entry ).toMillis() > now - minAgeMs ) {
							continue;	// too fresh; likely still being written
						}
					} catch ( IOException e ) {
						continue;
					}
					String name		= entry.getFileName().toString();
					String derivedKey	= name.substring( 0, name.length() - ".cache".length() );
					if ( !cache.get( derivedKey ).isPresent() ) {
						stranded = true;
						break;
					}
				}
			}

			if ( stranded && now - lastRebuildTimestamp >= RECONCILE_MIN_INTERVAL_MS ) {
				lastRebuildTimestamp = now;
				logger.warn(
				    "Spool directory contains entries the running store cannot read; rebuilding spool cache to reclaim them"
				);
				CacheService cacheService = runtime.getCacheService();
				cacheService.shutdownCache( spoolCache );
				cacheService.shutdownCache( bounceCache );
				ensureSpoolCaches( cacheService );
			}
		} catch ( Exception e ) {
			logger.error( "Spool directory reconciliation failed: " + e.getMessage() );
		}
	}

	protected static void onSpoolProcessed( ScheduledTask task, Optional<?> outcome ) {
		IStruct result = StructCaster.cast( outcome.get() );
		if ( result != null && ( result.getAsInteger( MailKeys.processed ) > 0 || result.getAsInteger( MailKeys.failures ) > 0 ) ) {
			logger.info( String.format(
			    "Mail Spool processed. Successfully sent [%d] messages with [%d] failures. Please check the logs for additional details",
			    result.getAsInteger( MailKeys.processed ),
			    result.getAsInteger( MailKeys.failures )
			) );
		}
	}

	protected static void onSpoolFailure( ScheduledTask task, Throwable exception ) {
		logger.debug( "Spool Task failed: " + exception.getMessage() );
	}

	/**
	 * Called before the scheduler is going to be shutdown
	 */
	@Override
	public void onShutdown() {
		logger.debug( "Mail Spool Scheduler has been shutdown." );
	}

	/**
	 * Called after the scheduler has registered all schedules
	 */
	@Override
	public void onStartup() {
		logger.debug( "The Mail Spool Scheduler has been started" );
	}

	/**
	 * Called whenever ANY task fails
	 *
	 * @task The task that got executed
	 *
	 * @param task      the scheduled task
	 * @param exception The ColdFusion exception object
	 */
	@Override
	public void onAnyTaskError( ScheduledTask task, Exception exception ) {
		logger.error( "An error occurred while execute the spool task " + task.getName() + ". The messge received was: " + exception.getMessage() );
	}

	/**
	 * Called whenever ANY task succeeds
	 *
	 * @task The task that got executed
	 *
	 * @result The result (if any) that the task produced
	 */
	@Override
	public void onAnyTaskSuccess( ScheduledTask task, Optional<?> result ) {
		logger.trace( "Mail Spool scheduled task " + task.getName() + " successfully completed." );
	}

}
