package com.crosswalkdata.di.trans.steps.cdc;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.pentaho.di.core.KettleClientEnvironment;
import org.pentaho.di.core.variables.Variables;

import java.util.List;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;

/** Runs only when -Dcdc.pg.port points at the test database (see README). */
public class PostgresDescribeIT {

  @BeforeClass
  public static void init() throws Exception {
    Assume.assumeTrue( System.getProperty( "cdc.pg.port" ) != null );
    KettleClientEnvironment.init();
  }

  @Test
  public void getFieldsMapsPostgresColumns() throws Exception {
    CdcInputMeta meta = new CdcInputMeta();
    meta.setDefault();
    meta.set( "host", "127.0.0.1" );
    meta.set( "port", System.getProperty( "cdc.pg.port" ) );
    meta.set( "database", "shop" );
    meta.set( "user", "cdc" );
    meta.set( "password", "cdcpass" );
    meta.set( "tables", "public.customers" );
    List<CdcField> fields = meta.describeFirstTable( new Variables() );
    assertEquals( "id:Integer name:String email:String credit_limit:BigNumber active:Boolean signup_date:Date "
      + "updated_at:Timestamp updated_tz:Timestamp",
      fields.stream().map( f -> f.getName() + ":" + f.getTypeDesc() ).collect( Collectors.joining( " " ) ) );
  }
}
