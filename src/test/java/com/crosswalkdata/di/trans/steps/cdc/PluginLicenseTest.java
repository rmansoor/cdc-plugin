package com.crosswalkdata.di.trans.steps.cdc;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.StepMeta;

import java.io.File;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class PluginLicenseTest {

  @BeforeClass
  public static void initKettle() throws Exception {
    KettleEnvironment.init( false );
  }

  @After
  public void restore() {
    PluginLicenseTestSupport.reset();
    System.clearProperty( "helix.license.file" );
  }

  @Test
  public void deniedCdcInputFailsInitialization() {
    PluginLicenseTestSupport.deny( "Plugin not purchased" );
    CdcInputMeta meta = new CdcInputMeta();
    meta.setDefault();
    CdcInputData data = new CdcInputData();
    TransMeta transMeta = new TransMeta();
    StepMeta stepMeta = new StepMeta( "step", meta );
    transMeta.addStep( stepMeta );
    CdcInput s = new CdcInput( stepMeta, data, 0, transMeta, new Trans( transMeta ) );
    assertFalse( s.init( meta, data ) );
    assertEquals( 1, s.getErrors() );
  }

  @Test
  public void denialNamesThePluginAndTheEntitlement() {
    PluginLicenseTestSupport.deny( "ENTITLEMENT_MISSING" );
    try {
      PluginLicense.require( "step" );
    } catch ( KettleException e ) {
      assertTrue( e.getMessage(), e.getMessage().contains( "plugin.cdc" ) && e.getMessage().contains( "CDC" ) );
      return;
    }
    throw new AssertionError( "expected a denial" );
  }

  @Test
  public void pdiWithoutTheRuntimeIsRefused() {
    PluginLicenseTestSupport.missingRuntime();
    try {
      PluginLicense.require( "step" );
    } catch ( KettleException e ) {
      assertTrue( e.getMessage().contains( "does not include plugin licensing" ) );
      return;
    }
    throw new AssertionError( "expected a refusal" );
  }

  @Test
  public void realRuntimeDeniesWithoutALicense() throws Exception {
    File none = File.createTempFile( "no-license", "" );
    none.delete();
    System.setProperty( "helix.license.file", none.getPath() );
    try {
      PluginLicense.require( "step" );
    } catch ( KettleException e ) {
      assertTrue( e.getMessage().contains( "cannot run" ) );
      return;
    }
    throw new AssertionError( "expected a denial" );
  }
}
