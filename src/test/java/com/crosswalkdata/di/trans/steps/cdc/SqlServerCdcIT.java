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
import static org.junit.Assert.assertTrue;

/**
 * CDC Input end to end on SQL Server: Get fields, the initial snapshot, then an insert, an update and a delete in
 * commit order, and an idle run. Runs only when -Dcdc.mssql.port points at the test database (see README). With
 * -Dcdc.mssql.saPassword it first creates the database, login, table and CDC capture itself, so a bare SQL Server
 * container (with MSSQL_AGENT_ENABLED=true) is enough.
 */
@FixMethodOrder( MethodSorters.NAME_ASCENDING )
public class SqlServerCdcIT {

  private static final String DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver";
  private static final String USER = "pdi";
  private static final String PASSWORD = "Pdi_user_2026!";
  private static String url;
  private static CdcRunner cdc;

  @BeforeClass
  public static void setUp() throws Exception {
    String port = System.getProperty( "cdc.mssql.port" );
    Assume.assumeTrue( port != null );
    url = "jdbc:sqlserver://127.0.0.1:" + port + ";databaseName=shop;encrypt=false";
    String sa = System.getProperty( "cdc.mssql.saPassword" );
    if ( sa != null ) {
      String master = "jdbc:sqlserver://127.0.0.1:" + port + ";encrypt=false";
      CdcRunner.admin( DRIVER, master, "sa", sa,
        "IF DB_ID('shop') IS NULL CREATE DATABASE shop",
        "IF SUSER_ID('pdi') IS NULL CREATE LOGIN pdi WITH PASSWORD = '" + PASSWORD + "', CHECK_POLICY = OFF" );
      CdcRunner.admin( DRIVER, master + ";databaseName=shop", "sa", sa,
        "IF USER_ID('pdi') IS NULL CREATE USER pdi FOR LOGIN pdi",
        "ALTER ROLE db_owner ADD MEMBER pdi",
        "IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = 'shop') = 0 EXEC sys.sp_cdc_enable_db",
        "IF OBJECT_ID('dbo.customers') IS NULL CREATE TABLE dbo.customers (id INT PRIMARY KEY, name NVARCHAR(100), "
          + "email NVARCHAR(200), credit_limit DECIMAL(12,2), active BIT, signup_date DATE, updated_at DATETIME2(3), "
          + "updated_tz DATETIMEOFFSET(3))",
        "IF (SELECT is_tracked_by_cdc FROM sys.tables WHERE name = 'customers') = 0 EXEC sys.sp_cdc_enable_table "
          + "@source_schema = N'dbo', @source_name = N'customers', @role_name = NULL, @supports_net_changes = 0" );
    }
    CdcRunner.sql( DRIVER, url, USER, PASSWORD,
      "DELETE FROM dbo.customers",
      "INSERT INTO dbo.customers VALUES (1, N'Ada', N'ada@example.com', 1500.25, 1, '2024-03-10', "
        + "'2026-03-29 02:30:00.123', '2026-03-29 01:30:00.000 +00:00')",
      "INSERT INTO dbo.customers VALUES (2, N'Grace', NULL, 0.10, 0, '2025-01-01', '2026-01-01 00:00:00', NULL)",
      "INSERT INTO dbo.customers VALUES (3, N'Linus', N'linus@example.com', 99999999.99, 1, '2023-12-31', "
        + "'2026-12-05 23:59:59.999', '2026-12-05 12:00:00.500 -05:00')" );
    awaitCaptureJob();
    cdc = new CdcRunner( "SQLSERVER", "127.0.0.1", port, "shop", USER, PASSWORD, "dbo.customers" );
  }

  /**
   * SQL Server's capture job copies committed changes into the change tables a few seconds later. A snapshot taken
   * before it catches up starts from an older position, so those rows would come again as inserts (at-least-once).
   * A real first run happens long after the rows were written; the test waits for the job the same way.
   */
  private static void awaitCaptureJob() throws Exception {
    java.util.Properties p = new java.util.Properties();
    p.setProperty( "user", USER );
    p.setProperty( "password", PASSWORD );
    java.sql.Driver d = (java.sql.Driver) Class.forName( DRIVER ).getDeclaredConstructor().newInstance();
    try ( java.sql.Connection c = d.connect( url, p ); java.sql.Statement s = c.createStatement() ) {
      for ( int i = 0; i < 60; i++ ) {
        try ( java.sql.ResultSet r = s.executeQuery( "SELECT COUNT(*) FROM cdc.dbo_customers_CT WHERE __$start_lsn >= "
          + "(SELECT MAX(__$start_lsn) FROM cdc.dbo_customers_CT) AND id = 3 AND __$operation = 2" ) ) {
          if ( r.next() && r.getInt( 1 ) > 0 ) {
            return;
          }
        }
        Thread.sleep( 1000 );
      }
    }
    throw new AssertionError( "SQL Server's CDC capture job did not pick up the test rows within 60 s" );
  }

  @Test
  public void a_getFieldsMapsSqlServerColumns() throws Exception {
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
    assertEquals( "2024-03-10", MySqlCdcIT.day( ada.get( "signup_date" ) ) );
    assertEquals( "2026-03-29 02:30:00.123", MySqlCdcIT.wallClock( ada.get( "updated_at" ) ) );
    // DATETIMEOFFSET is an exact instant
    assertEquals( java.time.Instant.parse( "2026-12-05T17:00:00.500Z" ),
      ( (java.util.Date) rows.get( 2 ).get( "updated_tz" ) ).toInstant() );
    assertEquals( "dbo.customers", ada.get( "cdc_table" ) );
    assertEquals( null, rows.get( 1 ).get( "email" ) );
  }

  @Test
  public void c_nextRunCapturesInsertUpdateDeleteInCommitOrder() throws Exception {
    CdcRunner.sql( DRIVER, url, USER, PASSWORD,
      "INSERT INTO dbo.customers VALUES (4, N'Barbara', N'b@example.com', 10.00, 1, '2026-12-05', '2026-12-05 10:00:00', NULL)",
      "UPDATE dbo.customers SET credit_limit = 2000.75, name = N'Ada L.' WHERE id = 1",
      "DELETE FROM dbo.customers WHERE id = 2" );
    // SQL Server's capture job copies changes from the log into the change tables a few seconds later
    List<Map<String, Object>> rows = cdc.run();
    assertEquals( "INSERT:4 UPDATE:1 DELETE:2", CdcRunner.ops( rows ) );
    assertEquals( "Ada L.", rows.get( 1 ).get( "name" ) );
    assertEquals( 0, new BigDecimal( "2000.75" ).compareTo( (BigDecimal) rows.get( 1 ).get( "credit_limit" ) ) );
    assertEquals( "Grace", rows.get( 2 ).get( "name" ) ); // a delete carries the old row
    String position = (String) rows.get( 0 ).get( "cdc_position" );
    assertTrue( String.valueOf( position ), position != null && position.matches( "[0-9a-f]{8}:[0-9a-f]{8}:[0-9a-f]{4}" ) );
  }

  @Test
  public void d_idleRunCapturesNothing() throws Exception {
    assertEquals( "", CdcRunner.ops( cdc.run() ) );
  }
}
