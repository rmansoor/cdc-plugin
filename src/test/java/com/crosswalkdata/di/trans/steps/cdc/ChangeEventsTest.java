package com.crosswalkdata.di.trans.steps.cdc;

import org.junit.BeforeClass;
import org.junit.Test;
import org.pentaho.di.core.KettleClientEnvironment;
import org.pentaho.di.core.row.value.ValueMetaBigNumber;
import org.pentaho.di.core.row.value.ValueMetaInteger;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.core.variables.Variables;
import org.pentaho.di.core.xml.XMLHandler;
import org.pentaho.metastore.api.IMetaStore;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Properties;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;

public class ChangeEventsTest {

  private static final ZoneId NY = ZoneId.of( "America/New_York" );

  @BeforeClass
  public static void init() throws Exception {
    KettleClientEnvironment.init();
  }

  private static String event( String op, String before, String after ) {
    String cols = "[{\"type\":\"int32\",\"field\":\"id\"},{\"type\":\"string\",\"name\":\"org.apache.kafka.connect.data.Decimal\",\"field\":\"amount\"},"
      + "{\"type\":\"int32\",\"name\":\"io.debezium.time.Date\",\"field\":\"day\"},"
      + "{\"type\":\"int64\",\"name\":\"io.debezium.time.MicroTimestamp\",\"field\":\"local_ts\"},"
      + "{\"type\":\"string\",\"name\":\"io.debezium.time.ZonedTimestamp\",\"field\":\"zoned_ts\"},"
      + "{\"type\":\"bytes\",\"field\":\"payload\"},{\"type\":\"boolean\",\"field\":\"active\"}]";
    return "{\"schema\":{\"fields\":[{\"field\":\"before\",\"fields\":" + cols + "},{\"field\":\"after\",\"fields\":" + cols + "}]},"
      + "\"payload\":{\"before\":" + before + ",\"after\":" + after + ",\"op\":\"" + op + "\","
      + "\"source\":{\"schema\":\"public\",\"table\":\"orders\",\"ts_ms\":1764936000000,\"lsn\":26966120}}}";
  }

  private static final String ROW = "{\"id\":7,\"amount\":\"12345.60\",\"day\":20425,\"local_ts\":1793514600123456,"
    + "\"zoned_ts\":\"2026-11-01T06:30:00.123456Z\",\"payload\":\"AAH/\",\"active\":true}";

  @Test
  public void typedValuesFromAnInsert() throws Exception {
    ChangeEvents.Event e = ChangeEvents.parse( event( "c", "null", ROW ), NY );
    assertEquals( ChangeEvents.Operation.INSERT, e.operation );
    assertEquals( "public.orders", e.table );
    assertEquals( Instant.ofEpochMilli( 1764936000000L ), e.committedAt );
    assertEquals( "0/19B7868", e.position );
    assertEquals( 7L, e.get( "ID" ) );
    assertEquals( new BigDecimal( "12345.60" ), e.get( "amount" ) );
    assertEquals( java.util.Date.from( java.time.LocalDate.of( 2025, 12, 3 ).atStartOfDay( NY ).toInstant() ), e.get( "day" ) );
    // naive timestamp: the wall clock 2026-11-01 06:30:00.123456, interpreted in the zone given to parse (not the
    // JVM's default zone, so the test passes on any machine)
    java.sql.Timestamp local = (java.sql.Timestamp) e.get( "local_ts" );
    assertEquals( java.time.LocalDateTime.of( 2026, 11, 1, 6, 30, 0, 123456000 ).atZone( NY ).toInstant(), local.toInstant() );
    assertEquals( Instant.parse( "2026-11-01T06:30:00.123456Z" ), ( (java.sql.Timestamp) e.get( "zoned_ts" ) ).toInstant() );
    assertArrayEquals( new byte[] { 0, 1, (byte) 255 }, (byte[]) e.get( "payload" ) );
    assertEquals( true, e.get( "active" ) );
  }

  @Test
  public void deletesUseTheBeforeImageAndSnapshotsAreLabelled() throws Exception {
    ChangeEvents.Event d = ChangeEvents.parse( event( "d", ROW, "null" ), NY );
    assertEquals( ChangeEvents.Operation.DELETE, d.operation );
    assertEquals( 7L, d.get( "id" ) );
    assertEquals( ChangeEvents.Operation.SNAPSHOT, ChangeEvents.parse( event( "r", "null", ROW ), NY ).operation );
  }

  /** MySQL sends schema changes (no "op") alongside rows, and names tables by database instead of schema. */
  @Test
  public void eventsWithoutAnOperationAreNotRowsAndMySqlTablesUseTheDatabase() throws Exception {
    assertNull( ChangeEvents.parse( "{\"schema\":{},\"payload\":{\"source\":{\"db\":\"shop\"},"
      + "\"ddl\":\"CREATE TABLE customers (id INT)\",\"tableChanges\":[]}}", NY ) );
    ChangeEvents.Event e = ChangeEvents.parse( "{\"payload\":{\"op\":\"c\",\"after\":{\"id\":1},"
      + "\"source\":{\"db\":\"shop\",\"table\":\"customers\",\"file\":\"mysql-bin.000003\",\"pos\":157}}}", NY );
    assertEquals( "shop.customers", e.table );
  }

  @Test
  public void conversionToFieldTypes() throws Exception {
    assertEquals( "7", CdcInput.convert( 7L, new ValueMetaString( "x" ) ) );
    assertEquals( new BigDecimal( "12345.60" ), CdcInput.convert( new BigDecimal( "12345.60" ), new ValueMetaBigNumber( "x" ) ) );
    assertEquals( 42L, CdcInput.convert( "42", new ValueMetaInteger( "x" ) ) );
    assertNull( CdcInput.convert( null, new ValueMetaInteger( "x" ) ) );
  }

  @Test
  public void settingsSurviveXmlAndBuildDebeziumConfig() throws Exception {
    CdcInputMeta meta = new CdcInputMeta();
    meta.setDefault();
    meta.set( "host", "db.internal" );
    meta.set( "password", "s3cret-pw" );
    meta.set( "tables", "public.orders, public.customers" );
    meta.set( "offset_file", "file:///tmp/pdi-cdc-test/orders.offsets" );
    meta.set( "snapshot_mode", "NO_DATA" );
    meta.setFields( new CdcField[] { new CdcField( "id", "id", org.pentaho.di.core.row.ValueMetaInterface.TYPE_INTEGER ) } );
    meta.setProperties( new String[] { "slot.drop.on.stop" }, new String[] { "true" } );
    String xml = meta.getXML();
    assertFalse( xml.contains( "s3cret-pw" ) );
    CdcInputMeta loaded = new CdcInputMeta();
    loaded.loadXML( XMLHandler.getSubNode( XMLHandler.loadXMLString( "<step>" + xml + "</step>" ), "step" ), null,
      (IMetaStore) null );
    assertEquals( "s3cret-pw", loaded.get( "password" ) );
    assertEquals( 1, loaded.getFields().length );
    Properties p = loaded.debeziumProperties( new Variables() );
    assertEquals( "io.debezium.connector.postgresql.PostgresConnector", p.getProperty( "connector.class" ) );
    assertEquals( "/tmp/pdi-cdc-test/orders.offsets", p.getProperty( "offset.storage.file.filename" ) );
    assertEquals( "public.orders,public.customers", p.getProperty( "table.include.list" ) );
    assertEquals( "no_data", p.getProperty( "snapshot.mode" ) );
    assertEquals( "true", p.getProperty( "slot.drop.on.stop" ) );
    loaded.set( "connector", "MYSQL" );
    assertEquals( "/tmp/pdi-cdc-test/orders.offsets.history",
      loaded.debeziumProperties( new Variables() ).getProperty( "schema.history.internal.file.filename" ) );
  }
}
