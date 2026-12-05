package com.crosswalkdata.di.trans.steps.cdc;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;

/**
 * CDC Input end to end on MySQL 8: Get fields, the initial snapshot, then an insert, an update and a delete in commit
 * order, and an idle run. Runs only when -Dcdc.mysql.port points at the test database (see README).
 */
@FixMethodOrder( MethodSorters.NAME_ASCENDING )
public class MySqlCdcIT {

  private static final String DRIVER = "com.mysql.cj.jdbc.Driver";
  private static String url;
  private static CdcRunner cdc;

  @BeforeClass
  public static void setUp() throws Exception {
    String port = System.getProperty( "cdc.mysql.port" );
    Assume.assumeTrue( port != null );
    url = "jdbc:mysql://127.0.0.1:" + port + "/shop?allowPublicKeyRetrieval=true&useSSL=false";
    CdcRunner.sql( DRIVER, url, "cdc", "cdcpass",
      "DELETE FROM customers",
      "INSERT INTO customers VALUES (1, 'Ada', 'ada@example.com', 1500.25, true, '2024-03-10', "
        + "'2026-03-29 02:30:00.123', '2026-03-29 01:30:00.000')",
      "INSERT INTO customers VALUES (2, 'Grace', NULL, 0.10, false, '2025-01-01', '2026-01-01 00:00:00', NULL)",
      "INSERT INTO customers VALUES (3, 'Linus', 'linus@example.com', 99999999.99, true, '2023-12-31', "
        + "'2026-12-05 23:59:59.999', '2026-12-05 12:00:00.500')" );
    cdc = new CdcRunner( "MYSQL", "127.0.0.1", port, "shop", "cdc", "cdcpass", "shop.customers" );
    cdc.meta.set( "server_id", "5411" );
  }

  @Test
  public void a_getFieldsMapsMySqlColumns() throws Exception {
    assertEquals( "id:Integer name:String email:String credit_limit:BigNumber active:Boolean signup_date:Date "
        + "updated_at:Timestamp updated_tz:Timestamp",
      cdc.describe().stream().map( f -> f.getName() + ":" + f.getTypeDesc() ).collect( Collectors.joining( " " ) ) );
  }

  @Test
  public void b_firstRunSnapshotsExistingRowsWithExactValues() throws Exception {
    List<Map<String, Object>> rows = cdc.run();
    assertEquals( "SNAPSHOT:1 SNAPSHOT:2 SNAPSHOT:3", CdcRunner.ops( rows ) );
    Map<String, Object> ada = rows.get( 0 );
    assertEquals( "Ada", ada.get( "name" ) );
    assertEquals( 0, new BigDecimal( "1500.25" ).compareTo( (BigDecimal) ada.get( "credit_limit" ) ) );
    assertEquals( Boolean.TRUE, ada.get( "active" ) );
    assertEquals( "2024-03-10", day( ada.get( "signup_date" ) ) );
    // DATETIME has no zone: the wall-clock value is kept, even inside a DST gap elsewhere
    assertEquals( "2026-03-29 02:30:00.123", wallClock( ada.get( "updated_at" ) ) );
    assertEquals( "shop.customers", ada.get( "cdc_table" ) );
    assertEquals( null, rows.get( 1 ).get( "email" ) );
    assertEquals( 0, new BigDecimal( "99999999.99" ).compareTo( (BigDecimal) rows.get( 2 ).get( "credit_limit" ) ) );
  }

  @Test
  public void c_nextRunCapturesInsertUpdateDeleteInCommitOrder() throws Exception {
    CdcRunner.sql( DRIVER, url, "cdc", "cdcpass",
      "INSERT INTO customers VALUES (4, 'Barbara', 'b@example.com', 10.00, true, '2026-12-05', '2026-12-05 10:00:00', NULL)",
      "UPDATE customers SET credit_limit = 2000.75, name = 'Ada L.' WHERE id = 1",
      "DELETE FROM customers WHERE id = 2" );
    List<Map<String, Object>> rows = cdc.run();
    assertEquals( "INSERT:4 UPDATE:1 DELETE:2", CdcRunner.ops( rows ) );
    assertEquals( "Ada L.", rows.get( 1 ).get( "name" ) );
    assertEquals( 0, new BigDecimal( "2000.75" ).compareTo( (BigDecimal) rows.get( 1 ).get( "credit_limit" ) ) );
    assertEquals( "Grace", rows.get( 2 ).get( "name" ) ); // a delete carries the old row
    String position = (String) rows.get( 0 ).get( "cdc_position" );
    assertEquals( position, true, position != null && position.matches( "mysql-bin\\.\\d+:\\d+" ) );
  }

  @Test
  public void d_idleRunCapturesNothing() throws Exception {
    assertEquals( "", CdcRunner.ops( cdc.run() ) );
  }

  static String day( Object date ) {
    return new java.text.SimpleDateFormat( "yyyy-MM-dd" ).format( (java.util.Date) date );
  }

  static String wallClock( Object ts ) {
    return new java.text.SimpleDateFormat( "yyyy-MM-dd HH:mm:ss.SSS" ).format( (java.util.Date) ts );
  }
}
