package com.crosswalkdata.di.trans.steps.cdc;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.pentaho.di.core.KettleClientEnvironment;
import org.pentaho.di.core.row.RowMeta;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.variables.VariableSpace;
import org.pentaho.di.core.variables.Variables;
import org.pentaho.di.repository.Repository;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.metastore.api.IMetaStore;

import java.lang.reflect.Method;
import java.util.Arrays;

import static org.junit.Assert.assertEquals;

/**
 * CWDI-399: the fields the step declares, through each way Kettle asks for them. From Kettle 11.1, TransMeta asks
 * through getFields(Bowl, ...), and BaseStepMeta's version of it declares nothing.
 *
 * Written with reflection so it compiles on every Kettle line; the Bowl case runs only where Bowl exists.
 */
public class CdcInputMetaFieldsTest {

  private static final String[] EXPECTED = { "id", "name", "cdc_op", "cdc_table", "cdc_ts", "cdc_position" };

  @BeforeClass
  public static void init() throws Exception {
    KettleClientEnvironment.init();
  }

  private static CdcInputMeta meta() {
    CdcInputMeta m = new CdcInputMeta();
    m.setFields( new CdcField[] {
      new CdcField( "id", "id", ValueMetaInterface.TYPE_INTEGER ),
      new CdcField( "name", "name", ValueMetaInterface.TYPE_STRING ) } );
    return m;
  }

  private static void assertDeclared( RowMetaInterface row ) {
    assertEquals( Arrays.asList( EXPECTED ), Arrays.asList( row.getFieldNames() ) );
  }

  @Test
  public void declaresItsFields() throws Exception {
    RowMetaInterface row = new RowMeta();
    meta().getFields( row, "cdc", null, null, new Variables(), null, null );
    assertDeclared( row );
  }

  @Test
  public void declaresItsFieldsWhenAskedWithABowl() throws Exception {
    Class<?> bowl;
    try {
      bowl = Class.forName( "org.pentaho.di.core.bowl.Bowl" );
    } catch ( ClassNotFoundException e ) {
      bowl = null;
    }
    Assume.assumeNotNull( bowl );
    Method withBowl;
    try {
      withBowl = CdcInputMeta.class.getMethod( "getFields", bowl, RowMetaInterface.class, String.class,
        RowMetaInterface[].class, StepMeta.class, VariableSpace.class, Repository.class, IMetaStore.class );
    } catch ( NoSuchMethodException e ) {
      withBowl = null; // Kettle 10.2 has Bowl, but steps aren't asked with it there
    }
    Assume.assumeNotNull( withBowl );
    Object defaultBowl = Class.forName( "org.pentaho.di.core.bowl.DefaultBowl" ).getMethod( "getInstance" ).invoke( null );

    RowMetaInterface row = new RowMeta();
    withBowl.invoke( meta(), defaultBowl, row, "cdc", null, null, new Variables(), null, null );
    assertDeclared( row );
  }
}
