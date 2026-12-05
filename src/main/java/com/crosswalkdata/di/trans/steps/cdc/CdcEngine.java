package com.crosswalkdata.di.trans.steps.cdc;

import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.Json;

import java.io.IOException;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs an embedded Debezium engine on its own thread and hands its batches to the caller.
 *
 * <p>Two commit modes. Per batch: a batch's source position is committed once the caller reports the events it passed
 * on ({@link Batch#done(int)}). Deferred: positions are only collected, and committed by {@link #commit()} when the
 * whole run succeeded; closing without committing keeps the previous position, so the next run re-delivers every
 * change of a failed run (at-least-once delivery).</p>
 */
public final class CdcEngine implements AutoCloseable {

  /** A batch of change events (JSON strings) waiting to be passed on. */
  public static final class Batch {
    public final List<ChangeEvent<String, String>> events;
    private final CountDownLatch finished = new CountDownLatch( 1 );
    private volatile int processed;

    Batch( List<ChangeEvent<String, String>> events ) {
      this.events = events;
    }

    /** Reports that the first {@code count} events were passed on; their position is then committed. */
    public void done( int count ) {
      processed = count;
      finished.countDown();
    }
  }

  private final BlockingQueue<Batch> queue = new LinkedBlockingQueue<>( 2 );
  private final AtomicReference<Throwable> failure = new AtomicReference<>();
  private final ExecutorService executor;
  private final DebeziumEngine<ChangeEvent<String, String>> engine;
  private volatile boolean closing;
  private volatile Batch current;
  private final boolean commitPerBatch;
  private final java.util.List<Object[]> pending = new java.util.ArrayList<>();

  public CdcEngine( Properties properties, boolean commitPerBatch ) {
    this.commitPerBatch = commitPerBatch;
    ClassLoader pluginLoader = CdcEngine.class.getClassLoader();
    // Debezium and Kafka Connect find their classes through the thread context class loader; inside PDI that is not
    // the plugin's class loader, so set it while building and on the engine thread.
    Thread thread = Thread.currentThread();
    ClassLoader previous = thread.getContextClassLoader();
    thread.setContextClassLoader( pluginLoader );
    try {
      engine = DebeziumEngine.create( Json.class )
        .using( properties )
        .notifying( this::handleBatch )
        .using( ( success, message, error ) -> {
          if ( !success && !closing ) {
            failure.compareAndSet( null, error != null ? error : new IllegalStateException( message ) );
          }
        } )
        .build();
    } finally {
      thread.setContextClassLoader( previous );
    }
    executor = Executors.newSingleThreadExecutor( r -> {
      Thread t = new Thread( r, "pdi-cdc-engine" );
      t.setContextClassLoader( pluginLoader );
      t.setDaemon( true );
      return t;
    } );
    executor.execute( engine );
  }

  private void handleBatch( List<ChangeEvent<String, String>> records,
                            DebeziumEngine.RecordCommitter<ChangeEvent<String, String>> committer )
    throws InterruptedException {
    if ( closing ) {
      return;
    }
    Batch batch = new Batch( records );
    queue.put( batch );
    batch.finished.await();
    if ( commitPerBatch ) {
      for ( int i = 0; i < batch.processed; i++ ) {
        committer.markProcessed( records.get( i ) );
      }
      if ( batch.processed > 0 ) {
        committer.markBatchFinished();
      }
    } else if ( batch.processed > 0 ) {
      synchronized ( pending ) {
        pending.add( new Object[] { committer, records.subList( 0, batch.processed ) } );
      }
    }
  }

  /** Deferred mode: commits the position of every event passed on so far; it is flushed when the engine closes. */
  @SuppressWarnings( "unchecked" )
  public void commit() throws InterruptedException {
    synchronized ( pending ) {
      DebeziumEngine.RecordCommitter<ChangeEvent<String, String>> last = null;
      for ( Object[] p : pending ) {
        last = (DebeziumEngine.RecordCommitter<ChangeEvent<String, String>>) p[ 0 ];
        for ( ChangeEvent<String, String> event : (List<ChangeEvent<String, String>>) p[ 1 ] ) {
          last.markProcessed( event );
        }
      }
      if ( last != null ) {
        last.markBatchFinished();
      }
      pending.clear();
    }
  }

  /** The next batch, or null when none arrived within the timeout. Throws if the engine failed. */
  public Batch next( long timeoutMillis ) throws IOException, InterruptedException {
    rethrow();
    Batch batch = queue.poll( timeoutMillis, TimeUnit.MILLISECONDS );
    rethrow();
    current = batch;
    return batch;
  }

  private void rethrow() throws IOException {
    Throwable t = failure.get();
    if ( t != null ) {
      Throwable root = t;
      while ( root.getCause() != null && root.getCause() != root ) {
        root = root.getCause();
      }
      String detail = root.getMessage() != null ? root.getMessage() : root.toString();
      throw new IOException( "The CDC engine stopped: " + detail, t );
    }
  }

  /** Stops the engine and flushes the committed position. Unreported batches are released uncommitted. */
  @Override
  public void close() {
    closing = true;
    Batch pending = current;
    if ( pending != null && pending.finished.getCount() > 0 ) {
      pending.done( 0 );
    }
    Batch queued;
    while ( ( queued = queue.poll() ) != null ) {
      queued.done( 0 );
    }
    try {
      engine.close();
    } catch ( IOException ignored ) {
      // closing anyway
    }
    executor.shutdown();
    try {
      executor.awaitTermination( 30, TimeUnit.SECONDS );
    } catch ( InterruptedException e ) {
      Thread.currentThread().interrupt();
    }
  }
}
