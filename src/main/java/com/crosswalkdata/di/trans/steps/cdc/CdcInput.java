package com.crosswalkdata.di.trans.steps.cdc;

import io.debezium.engine.ChangeEvent;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.row.RowDataUtil;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaBigNumber;
import org.pentaho.di.core.row.value.ValueMetaBinary;
import org.pentaho.di.core.row.value.ValueMetaBoolean;
import org.pentaho.di.core.row.value.ValueMetaDate;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.core.row.value.ValueMetaNumber;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.core.row.value.ValueMetaTimestamp;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.BaseStep;
import org.pentaho.di.trans.step.StepDataInterface;
import org.pentaho.di.trans.step.StepInterface;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.ZoneId;

/**
 * Streams database changes as rows: one row per inserted, updated or deleted row (and per existing row during the
 * initial snapshot). Stops when no change arrived for the idle timeout, after the maximum number of changes, or when
 * the transformation is stopped; the next run continues from the committed position.
 *
 * <p>With an idle timeout the position is committed only when the whole transformation finished without errors (so a
 * failure in any later step re-delivers the changes next run). Without one (continuous capture) it is committed per
 * batch as rows are passed on.</p>
 */
public class CdcInput extends BaseStep implements StepInterface {

  private static final long POLL_MILLIS = 500;

  private CdcInputMeta meta;
  private CdcInputData data;

  public CdcInput( StepMeta stepMeta, StepDataInterface sdi, int copyNr, TransMeta transMeta, Trans trans ) {
    super( stepMeta, sdi, copyNr, transMeta, trans );
  }

  @Override
  public boolean init( StepMetaInterface smi, StepDataInterface sdi ) {
    meta = (CdcInputMeta) smi;
    data = (CdcInputData) sdi;
    // License gate first: no connection, request or other side effect happens before it allows the run.
    try {
      // Writes files / captures changes: a preview without a license is refused, never capped (CWDI-163).
      PluginLicense.forStep( this, false );
    } catch ( org.pentaho.di.core.exception.KettleException denied ) {
      logError( denied.getMessage() );
      setErrors( 1 );
      return false;
    }
    if ( !super.init( smi, sdi ) ) {
      return false;
    }
    try {
      data.properties = meta.debeziumProperties( this );
    } catch ( KettleException e ) {
      logError( e.getMessage() );
      return false;
    }
    data.idleMillis = Math.max( 0, Const.toInt( environmentSubstitute( meta.idleSeconds ), 10 ) ) * 1000L;
    data.maxEvents = Math.max( 0, Const.toLong( environmentSubstitute( meta.maxEvents ), 0 ) );
    return true;
  }

  @Override
  public boolean processRow( StepMetaInterface smi, StepDataInterface sdi ) throws KettleException {
    if ( first ) {
      first = false;
      data.outputRowMeta = new RowMeta();
      meta.getFields( data.outputRowMeta, getStepname(), null, null, this, repository, metaStore );
      data.zone = ZoneId.systemDefault();
      logBasic( "Starting change data capture for " + data.properties.getProperty( "table.include.list" ) );
      data.commitAtEnd = data.idleMillis > 0;
      data.engine = new CdcEngine( data.properties, !data.commitAtEnd );
      data.lastActivity = System.currentTimeMillis();
      if ( data.commitAtEnd ) {
        CdcEngine engine = data.engine;
        getTrans().addTransListener( new org.pentaho.di.trans.TransAdapter() {
          @Override
          public void transFinished( Trans trans ) {
            boolean success = trans.getErrors() == 0 && !trans.isStopped();
            try {
              if ( success ) {
                engine.commit();
              }
            } catch ( InterruptedException e ) {
              Thread.currentThread().interrupt();
              success = false;
            } finally {
              engine.close();
            }
            if ( success ) {
              logBasic( "Committed the capture position" );
            } else {
              logBasic( "The transformation did not succeed: the capture position was not committed, so these changes"
                + " will be read again on the next run" );
            }
          }
        } );
      }
    }
    if ( isStopped() || limitReached() ) {
      return finish();
    }
    CdcEngine.Batch batch;
    try {
      batch = data.engine.next( POLL_MILLIS );
    } catch ( IOException e ) {
      throw new KettleException( e.getMessage(), e );
    } catch ( InterruptedException e ) {
      Thread.currentThread().interrupt();
      return finish();
    }
    if ( batch == null ) {
      if ( data.idleMillis > 0 && System.currentTimeMillis() - data.lastActivity >= data.idleMillis ) {
        logBasic( "No changes for " + data.idleMillis / 1000 + " s; stopping" );
        return finish();
      }
      return true;
    }
    int passed = 0;
    try {
      for ( ChangeEvent<String, String> event : batch.events ) {
        if ( limitReached() || isStopped() ) {
          break;
        }
        ChangeEvents.Event change = event.value() == null ? null : ChangeEvents.parse( event.value(), data.zone );
        if ( change != null ) {
          putRow( data.outputRowMeta, row( change ) );
          data.events++;
          incrementLinesInput();
        }
        passed++;
      }
    } catch ( IOException e ) {
      throw new KettleException( "Unable to read a change event: " + e.getMessage(), e );
    } finally {
      batch.done( passed ); // commits the position of the events passed on
    }
    data.lastActivity = System.currentTimeMillis();
    if ( checkFeedback( data.events ) && log.isBasic() ) {
      logBasic( "Captured " + data.events + " changes" );
    }
    return true;
  }

  private boolean limitReached() {
    return data.maxEvents > 0 && data.events >= data.maxEvents;
  }

  private boolean finish() {
    logBasic( "Captured " + data.events + " change(s)" );
    if ( !data.commitAtEnd ) {
      closeEngine(); // deferred mode closes in the transformation listener, after commit
    }
    setOutputDone();
    return false;
  }

  private Object[] row( ChangeEvents.Event event ) throws KettleException {
    Object[] out = RowDataUtil.allocateRowData( data.outputRowMeta.size() );
    CdcField[] fields = meta.getFields();
    for ( int i = 0; i < fields.length; i++ ) {
      out[ i ] = convert( event.get( fields[ i ].effectiveColumn() ), data.outputRowMeta.getValueMeta( i ) );
    }
    int next = fields.length;
    if ( !Const.isEmpty( meta.operationField ) ) {
      out[ next++ ] = event.operation.name();
    }
    if ( !Const.isEmpty( meta.tableField ) ) {
      out[ next++ ] = event.table;
    }
    if ( !Const.isEmpty( meta.timestampField ) ) {
      out[ next++ ] = event.committedAt == null ? null : java.sql.Timestamp.from( event.committedAt );
    }
    if ( !Const.isEmpty( meta.positionField ) ) {
      out[ next ] = event.position;
    }
    return out;
  }

  /** Converts a natural Java value to the field's PDI type with PDI's own conversion. */
  static Object convert( Object value, ValueMetaInterface target ) throws KettleException {
    if ( value == null ) {
      return null;
    }
    ValueMetaInterface source;
    if ( value instanceof Long ) {
      source = new ValueMetaInteger( "v" );
    } else if ( value instanceof Double ) {
      source = new ValueMetaNumber( "v" );
    } else if ( value instanceof BigDecimal ) {
      source = new ValueMetaBigNumber( "v" );
    } else if ( value instanceof Boolean ) {
      source = new ValueMetaBoolean( "v" );
    } else if ( value instanceof java.sql.Timestamp ) {
      source = new ValueMetaTimestamp( "v" );
    } else if ( value instanceof java.util.Date ) {
      source = new ValueMetaDate( "v" );
    } else if ( value instanceof byte[] ) {
      source = new ValueMetaBinary( "v" );
    } else {
      source = new ValueMetaString( "v" );
      value = value.toString();
    }
    if ( source.getType() == target.getType() ) {
      return value;
    }
    if ( target.getType() == ValueMetaInterface.TYPE_DATE && value instanceof java.util.Date ) {
      return new java.util.Date( ( (java.util.Date) value ).getTime() );
    }
    return target.convertData( source, value );
  }

  private void closeEngine() {
    if ( data.engine != null ) {
      data.engine.close();
      data.engine = null;
    }
  }

  @Override
  public void dispose( StepMetaInterface smi, StepDataInterface sdi ) {
    data = (CdcInputData) sdi;
    if ( !data.commitAtEnd ) {
      closeEngine();
    }
    super.dispose( smi, sdi );
  }
}
