package com.crosswalkdata.di.trans.steps.cdc;

import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.plugins.StepPluginType;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.variables.Variables;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.RowAdapter;
import org.pentaho.di.trans.step.StepInterface;
import org.pentaho.di.trans.step.StepMeta;

import java.io.File;
import java.nio.file.Files;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Runs the CDC Input step end to end inside a real transformation (no Spoon, no Pan) and collects the rows it
 * writes, for the database integration tests. Each test class owns one offset file, so runs resume like scheduled
 * batch runs do.
 */
final class CdcRunner {

  private static boolean registered;

  final CdcInputMeta meta = new CdcInputMeta();
  private final File offsets;

  CdcRunner( String connector, String host, String port, String database, String user, String password,
             String tables ) throws Exception {
    init();
    meta.setDefault();
    meta.set( "connector", connector );
    meta.set( "host", host );
    meta.set( "port", port );
    meta.set( "database", database );
    meta.set( "user", user );
    meta.set( "password", password );
    meta.set( "tables", tables );
    meta.set( "idle_seconds", "6" );
    offsets = Files.createTempDirectory( "cdc-it" ).resolve( "offsets.dat" ).toFile();
    meta.set( "offset_file", offsets.getPath() );
  }

  static synchronized void init() throws Exception {
    if ( !registered ) {
      KettleEnvironment.init( false );
      // register the step as PDI would from its @Step annotation in a plugin folder
      StepPluginType.getInstance().handlePluginAnnotation( CdcInputMeta.class,
        CdcInputMeta.class.getAnnotation( org.pentaho.di.core.annotations.Step.class ), new ArrayList<>(), true, null );
      registered = true;
    }
  }

  /** Get fields, then use those fields for the runs. */
  List<CdcField> describe() throws KettleException {
    List<CdcField> fields = meta.describeFirstTable( new Variables() );
    meta.setFields( fields.toArray( new CdcField[ 0 ] ) );
    return fields;
  }

  /** One batch run: until the idle timeout. Returns each row as field name to value, in order. */
  List<Map<String, Object>> run() throws Exception {
    PluginLicenseTestSupport.allow(); // these tests are about capture; PluginLicenseTest covers the license gate
    TransMeta transMeta = new TransMeta();
    transMeta.setName( "cdc-it" );
    StepMeta step = new StepMeta( "cdc", meta );
    transMeta.addStep( step );
    // PDI runs only steps joined by hops: the rows go on to a Dummy step, as in a real transformation
    StepMeta sink = new StepMeta( "sink", new org.pentaho.di.trans.steps.dummytrans.DummyTransMeta() );
    transMeta.addStep( sink );
    transMeta.addTransHop( new org.pentaho.di.trans.TransHopMeta( step, sink ) );
    Trans trans = new Trans( transMeta );
    trans.prepareExecution( null );
    List<Map<String, Object>> rows = Collections.synchronizedList( new ArrayList<>() );
    StepInterface running = trans.findRunThread( "cdc" );
    running.addRowListener( new RowAdapter() {
      @Override
      public void rowWrittenEvent( RowMetaInterface rowMeta, Object[] row ) {
        Map<String, Object> m = new LinkedHashMap<>();
        for ( int i = 0; i < rowMeta.size(); i++ ) {
          m.put( rowMeta.getValueMeta( i ).getName(), row[ i ] );
        }
        rows.add( m );
      }
    } );
    trans.startThreads();
    try {
      trans.waitUntilFinished();
    } finally {
      PluginLicenseTestSupport.reset();
    }
    if ( trans.getErrors() > 0 ) {
      throw new AssertionError( "The CDC transformation failed; see the log above" );
    }
    return new ArrayList<>( rows );
  }

  /** Runs SQL statements over JDBC with a driver bundled for Debezium. */
  static void sql( String driver, String url, String user, String password, String... statements ) throws Exception {
    try ( Connection c = connect( driver, url, user, password, 0 ); Statement s = c.createStatement() ) {
      for ( String statement : statements ) {
        s.execute( statement );
      }
    }
  }

  /**
   * Connects, retrying for up to {@code waitSeconds} while a freshly started database container is still coming up.
   */
  static Connection connect( String driver, String url, String user, String password, int waitSeconds )
    throws Exception {
    Properties p = new Properties();
    p.setProperty( "user", user );
    p.setProperty( "password", password );
    Driver d = (Driver) Class.forName( driver ).getDeclaredConstructor().newInstance();
    long until = System.currentTimeMillis() + waitSeconds * 1000L;
    while ( true ) {
      try {
        Connection c = d.connect( url, p );
        if ( c != null ) {
          return c;
        }
        throw new java.sql.SQLException( "No driver accepted " + url );
      } catch ( java.sql.SQLException e ) {
        if ( System.currentTimeMillis() > until ) {
          throw e;
        }
        Thread.sleep( 2000 );
      }
    }
  }

  /** Runs admin statements one by one, ignoring none: each must be safe to repeat (IF NOT EXISTS). */
  static void admin( String driver, String url, String user, String password, String... statements ) throws Exception {
    try ( Connection c = connect( driver, url, user, password, 120 ); Statement s = c.createStatement() ) {
      for ( String statement : statements ) {
        s.execute( statement );
      }
    }
  }

  /** "op:id" for each row, to check order and operations at a glance. */
  static String ops( List<Map<String, Object>> rows ) {
    List<String> out = new ArrayList<>();
    for ( Map<String, Object> r : rows ) {
      out.add( r.get( "cdc_op" ) + ":" + r.get( "id" ) );
    }
    return String.join( " ", out );
  }
}
