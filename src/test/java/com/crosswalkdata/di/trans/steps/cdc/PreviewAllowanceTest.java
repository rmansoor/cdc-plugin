package com.crosswalkdata.di.trans.steps.cdc;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;
import org.pentaho.di.core.BlockingRowSet;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.BaseStep;
import org.pentaho.di.trans.step.RowAdapter;
import org.pentaho.di.trans.step.StepMeta;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;

/** CWDI-162/163: what each step does in a Spoon preview and a real run, licensed or not. */
public class PreviewAllowanceTest {

  @BeforeClass
  public static void init() throws Exception {
    KettleEnvironment.init( false );
  }

  @After
  public void restore() {
    PluginLicenseTestSupport.reset();
  }

  private static RowMetaInterface layout() {
    RowMeta rm = new RowMeta();
    rm.addValueMeta( new ValueMetaInteger( "n" ) );
    return rm;
  }

  /** Sends 500 rows through the step's putRow and counts those that leave it. */
  private static int sent( BaseStep step ) throws Exception {
    AtomicInteger out = new AtomicInteger();
    step.addRowListener( new RowAdapter() {
      @Override
      public void rowWrittenEvent( RowMetaInterface rowMeta, Object[] row ) {
        out.incrementAndGet();
      }
    } );
    for ( long i = 0; i < 500; i++ ) {
      step.putRow( layout(), new Object[] { i } );
    }
    return out.get();
  }

  /** Feeds 500 rows into the step's input and counts those its getRow hands to the step. */
  private static int read( BaseStep step ) throws Exception {
    BlockingRowSet in = new BlockingRowSet( 1000 );
    in.setRowMeta( layout() );
    for ( long i = 0; i < 500; i++ ) {
      in.putRow( layout(), new Object[] { i } );
    }
    in.setDone();
    step.addRowSetToInputRowSets( in );
    int n = 0;
    while ( step.getRow() != null ) {
      n++;
    }
    return n;
  }

  private static com.crosswalkdata.di.trans.steps.cdc.CdcInput cdcInput( boolean preview ) {
    com.crosswalkdata.di.trans.steps.cdc.CdcInputMeta meta = new com.crosswalkdata.di.trans.steps.cdc.CdcInputMeta();
    meta.setDefault();
    TransMeta transMeta = new TransMeta();
    StepMeta stepMeta = new StepMeta( "CDC Input", meta );
    transMeta.addStep( stepMeta );
    Trans trans = new Trans( transMeta );
    trans.setPreview( preview );
    trans.setRunning( true ); // putRow waits for a running transformation
    com.crosswalkdata.di.trans.steps.cdc.CdcInput step = new com.crosswalkdata.di.trans.steps.cdc.CdcInput( stepMeta, new com.crosswalkdata.di.trans.steps.cdc.CdcInputData(), 0, transMeta, trans );
    step.init( meta, step.getStepDataInterface() ); // the license decision is made first; other settings may be incomplete
    return step;
  }

  @Test
  public void cdcInputNotLicensedPreviewIsRefused() {
    PluginLicenseTestSupport.deny( "Plugin not purchased" );
    assertEquals( "CDC Input writes or captures data: no capped preview", 1, cdcInput( true ).getErrors() );
  }

  @Test
  public void cdcInputNotLicensedRealRunIsRefused() {
    PluginLicenseTestSupport.deny( "Plugin not purchased" );
    assertEquals( 1, cdcInput( false ).getErrors() );
  }

  @Test
  public void cdcInputLicensedPreviewIsAllowed() {
    PluginLicenseTestSupport.allow();
    assertEquals( 0, cdcInput( true ).getErrors() );
  }
}
