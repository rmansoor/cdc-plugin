package com.crosswalkdata.di.trans.steps.cdc;

import org.pentaho.di.core.CheckResult;
import org.pentaho.di.core.CheckResultInterface;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.annotations.Step;
import org.pentaho.di.core.database.DatabaseMeta;
import org.pentaho.di.core.encryption.Encr;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.exception.KettlePluginException;
import org.pentaho.di.core.exception.KettleStepException;
import org.pentaho.di.core.exception.KettleXMLException;
import org.pentaho.di.core.injection.Injection;
import org.pentaho.di.core.injection.InjectionDeep;
import org.pentaho.di.core.injection.InjectionSupported;
import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaFactory;
import org.pentaho.di.core.row.value.ValueMetaString;
import org.pentaho.di.core.row.value.ValueMetaTimestamp;
import org.pentaho.di.core.variables.VariableSpace;
import org.pentaho.di.core.xml.XMLHandler;
import org.pentaho.di.repository.ObjectId;
import org.pentaho.di.repository.Repository;
import org.pentaho.di.trans.Trans;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.BaseStepMeta;
import org.pentaho.di.trans.step.StepDataInterface;
import org.pentaho.di.trans.step.StepInterface;
import org.pentaho.di.trans.step.StepMeta;
import org.pentaho.di.trans.step.StepMetaInterface;
import org.pentaho.metastore.api.IMetaStore;
import org.w3c.dom.Node;

import java.io.File;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;

/**
 * Settings of the "CDC Input (Debezium)" step. Every {@code @Injection} string field is a setting, stored in XML and
 * the repository under its lower-case injection name; {@link #SECRETS} are stored with PDI's password encoding.
 */
@Step(
  id = "CdcInput",
  name = "CdcInput.Name",
  description = "CdcInput.Description",
  image = "com/crosswalkdata/di/trans/steps/cdc/cdc-input.svg",
  categoryDescription = "i18n:org.pentaho.di.trans.step:BaseStep.Category.Input",
  i18nPackageName = "com.crosswalkdata.di.trans.steps.cdc",
  documentationUrl = "CdcInput.DocumentationURL" )
@InjectionSupported( localizationPrefix = "CdcInput.Injection.", groups = { "FIELDS", "PROPERTIES" } )
public class CdcInputMeta extends BaseStepMeta implements StepMetaInterface {

  public enum Connector { POSTGRES, MYSQL, SQLSERVER }

  static final String[] SECRETS = { "password" };

  /** POSTGRES, MYSQL or SQLSERVER. */
  @Injection( name = "CONNECTOR" ) String connector = "POSTGRES";
  @Injection( name = "HOST" ) String host;
  @Injection( name = "PORT" ) String port;
  @Injection( name = "DATABASE" ) String database;
  @Injection( name = "USER" ) String user;
  @Injection( name = "PASSWORD" ) String password;
  /** Comma-separated schema.table names (regular expressions allowed, as in Debezium). */
  @Injection( name = "TABLES" ) String tables;
  /** INITIAL (existing rows first, then changes), NO_DATA (changes only), ALWAYS or INITIAL_ONLY. */
  @Injection( name = "SNAPSHOT_MODE" ) String snapshotMode = "INITIAL";
  /** Where the source position is kept between runs; required. */
  @Injection( name = "OFFSET_FILE" ) String offsetFile;
  @Injection( name = "SLOT_NAME" ) String slotName = "pdi_cdc";
  @Injection( name = "PUBLICATION_NAME" ) String publicationName = "pdi_cdc";
  @Injection( name = "SERVER_ID" ) String serverId = "5400";
  /** Stop after this many seconds without changes; 0 = keep running until the transformation is stopped. */
  @Injection( name = "IDLE_SECONDS" ) String idleSeconds = "10";
  /** Stop after this many changes; empty or 0 = no limit. */
  @Injection( name = "MAX_EVENTS" ) String maxEvents;
  @Injection( name = "OPERATION_FIELD" ) String operationField = "cdc_op";
  @Injection( name = "TABLE_FIELD" ) String tableField = "cdc_table";
  @Injection( name = "TIMESTAMP_FIELD" ) String timestampField = "cdc_ts";
  @Injection( name = "POSITION_FIELD" ) String positionField = "cdc_position";

  @Injection( name = "PROPERTY_NAME", group = "PROPERTIES" ) String[] propertyNames = new String[ 0 ];
  @Injection( name = "PROPERTY_VALUE", group = "PROPERTIES" ) String[] propertyValues = new String[ 0 ];
  @InjectionDeep CdcField[] fields = new CdcField[ 0 ];

  /** The scalar settings: every @Injection String field. */
  static List<Field> settings() {
    List<Field> out = new ArrayList<>();
    for ( Field f : CdcInputMeta.class.getDeclaredFields() ) {
      if ( f.getType() == String.class && f.isAnnotationPresent( Injection.class ) ) {
        f.setAccessible( true );
        out.add( f );
      }
    }
    return out;
  }

  static String tag( Field f ) {
    return f.getAnnotation( Injection.class ).name().toLowerCase( Locale.ROOT );
  }

  public String get( String tag ) {
    for ( Field f : settings() ) {
      if ( tag( f ).equals( tag ) ) {
        try {
          return (String) f.get( this );
        } catch ( IllegalAccessException e ) {
          throw new IllegalStateException( e );
        }
      }
    }
    throw new IllegalArgumentException( "Unknown setting " + tag );
  }

  public void set( String tag, String value ) {
    for ( Field f : settings() ) {
      if ( tag( f ).equals( tag ) ) {
        try {
          f.set( this, value );
          return;
        } catch ( IllegalAccessException e ) {
          throw new IllegalStateException( e );
        }
      }
    }
    throw new IllegalArgumentException( "Unknown setting " + tag );
  }

  private static boolean secret( String tag ) {
    for ( String s : SECRETS ) {
      if ( s.equals( tag ) ) {
        return true;
      }
    }
    return false;
  }

  @Override
  public void setDefault() {
    CdcInputMeta fresh = new CdcInputMeta();
    for ( Field f : settings() ) {
      try {
        f.set( this, f.get( fresh ) );
      } catch ( IllegalAccessException e ) {
        throw new IllegalStateException( e );
      }
    }
    propertyNames = propertyValues = new String[ 0 ];
    fields = new CdcField[ 0 ];
  }

  @Override
  public Object clone() {
    CdcInputMeta copy = (CdcInputMeta) super.clone();
    copy.propertyNames = propertyNames.clone();
    copy.propertyValues = propertyValues.clone();
    copy.fields = new CdcField[ fields.length ];
    for ( int i = 0; i < fields.length; i++ ) {
      copy.fields[ i ] = fields[ i ].clone();
    }
    return copy;
  }

  Connector connector( VariableSpace space ) throws KettleException {
    try {
      return Connector.valueOf( Const.NVL( space.environmentSubstitute( connector ), "POSTGRES" ).trim().toUpperCase( Locale.ROOT ) );
    } catch ( IllegalArgumentException e ) {
      throw new KettleException( "Unknown CDC connector '" + connector + "'; use POSTGRES, MYSQL or SQLSERVER" );
    }
  }

  /** The Debezium engine configuration. */
  public Properties debeziumProperties( VariableSpace space ) throws KettleException {
    Connector c = connector( space );
    String offsets = localPath( space.environmentSubstitute( offsetFile ) );
    if ( Const.isEmpty( offsets ) ) {
      throw new KettleException( "An offset file is required: it records how far the changes were read" );
    }
    if ( Const.isEmpty( space.environmentSubstitute( host ) ) || Const.isEmpty( space.environmentSubstitute( tables ) ) ) {
      throw new KettleException( "The database host and the tables to capture are required" );
    }
    File parent = new File( offsets ).getAbsoluteFile().getParentFile();
    if ( parent != null && !parent.exists() && !parent.mkdirs() ) {
      throw new KettleException( "Unable to create the folder for the offset file: " + parent );
    }
    Properties p = new Properties();
    p.setProperty( "name", "pdi-cdc" );
    p.setProperty( "topic.prefix", "pdi" );
    p.setProperty( "offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore" );
    p.setProperty( "offset.storage.file.filename", offsets );
    p.setProperty( "offset.flush.interval.ms", "0" );
    p.setProperty( "converter.schemas.enable", "true" );
    p.setProperty( "decimal.handling.mode", "string" );
    p.setProperty( "tombstones.on.delete", "false" );
    p.setProperty( "database.hostname", space.environmentSubstitute( host ) );
    p.setProperty( "database.user", Const.NVL( space.environmentSubstitute( user ), "" ) );
    p.setProperty( "database.password",
      Const.NVL( Encr.decryptPasswordOptionallyEncrypted( space.environmentSubstitute( password ) ), "" ) );
    p.setProperty( "table.include.list", space.environmentSubstitute( tables ).replaceAll( "\\s+", "" ) );
    p.setProperty( "snapshot.mode", Const.NVL( space.environmentSubstitute( snapshotMode ), "INITIAL" ).trim().toLowerCase( Locale.ROOT ) );
    String db = space.environmentSubstitute( database );
    String history = offsets + ".history";
    switch ( c ) {
      case POSTGRES:
        p.setProperty( "connector.class", "io.debezium.connector.postgresql.PostgresConnector" );
        p.setProperty( "database.port", Const.NVL( space.environmentSubstitute( port ), "5432" ) );
        p.setProperty( "database.dbname", Const.NVL( db, "postgres" ) );
        p.setProperty( "plugin.name", "pgoutput" );
        p.setProperty( "slot.name", Const.NVL( space.environmentSubstitute( slotName ), "pdi_cdc" ) );
        p.setProperty( "publication.name", Const.NVL( space.environmentSubstitute( publicationName ), "pdi_cdc" ) );
        p.setProperty( "publication.autocreate.mode", "filtered" );
        break;
      case MYSQL:
        p.setProperty( "connector.class", "io.debezium.connector.mysql.MySqlConnector" );
        p.setProperty( "database.port", Const.NVL( space.environmentSubstitute( port ), "3306" ) );
        p.setProperty( "database.server.id", Const.NVL( space.environmentSubstitute( serverId ), "5400" ) );
        if ( !Const.isEmpty( db ) ) {
          p.setProperty( "database.include.list", db );
        }
        p.setProperty( "schema.history.internal", "io.debezium.storage.file.history.FileSchemaHistory" );
        p.setProperty( "schema.history.internal.file.filename", history );
        p.setProperty( "include.schema.changes", "false" ); // DDL events are not rows
        break;
      default:
        p.setProperty( "connector.class", "io.debezium.connector.sqlserver.SqlServerConnector" );
        p.setProperty( "database.port", Const.NVL( space.environmentSubstitute( port ), "1433" ) );
        p.setProperty( "database.names", Const.NVL( db, "" ) );
        p.setProperty( "database.encrypt", "false" );
        p.setProperty( "schema.history.internal", "io.debezium.storage.file.history.FileSchemaHistory" );
        p.setProperty( "schema.history.internal.file.filename", history );
        p.setProperty( "include.schema.changes", "false" ); // DDL events are not rows
        break;
    }
    for ( int i = 0; i < propertyNames.length; i++ ) {
      if ( !Const.isEmpty( propertyNames[ i ] ) ) {
        p.setProperty( propertyNames[ i ].trim(), Const.NVL( space.environmentSubstitute( propertyValues[ i ] ), "" ) );
      }
    }
    return p;
  }

  /**
   * A local file path. PDI's ${Internal.Entry.Current.Directory} is a file: URL (file:///dir), which Debezium would
   * otherwise treat as a relative path.
   */
  static String localPath( String value ) throws KettleException {
    if ( value == null || !value.trim().regionMatches( true, 0, "file:", 0, 5 ) ) {
      return value;
    }
    try {
      return java.nio.file.Paths.get( java.net.URI.create( value.trim().replace( " ", "%20" ) ) ).toString();
    } catch ( IllegalArgumentException e ) {
      throw new KettleException( "The offset file must be on the local file system, not " + value );
    }
  }

  /**
   * Reads the columns of the first configured table over JDBC (with the drivers bundled for Debezium) and maps them
   * to PDI types, for Get fields.
   */
  public List<CdcField> describeFirstTable( VariableSpace space ) throws KettleException {
    Connector c = connector( space );
    String first = Const.NVL( space.environmentSubstitute( tables ), "" ).split( "," )[ 0 ].trim();
    if ( first.isEmpty() ) {
      throw new KettleException( "Enter the tables to capture first" );
    }
    String schema = first.contains( "." ) ? first.substring( 0, first.lastIndexOf( '.' ) ) : null;
    String table = first.substring( first.lastIndexOf( '.' ) + 1 );
    String h = space.environmentSubstitute( host );
    String db = Const.NVL( space.environmentSubstitute( database ), "" );
    String url;
    String driver;
    switch ( c ) {
      case POSTGRES:
        url = "jdbc:postgresql://" + h + ":" + Const.NVL( space.environmentSubstitute( port ), "5432" ) + "/" + db;
        driver = "org.postgresql.Driver";
        break;
      case MYSQL:
        url = "jdbc:mysql://" + h + ":" + Const.NVL( space.environmentSubstitute( port ), "3306" ) + "/" + db;
        driver = "com.mysql.cj.jdbc.Driver";
        schema = null;
        break;
      default:
        url = "jdbc:sqlserver://" + h + ":" + Const.NVL( space.environmentSubstitute( port ), "1433" )
          + ";databaseName=" + db + ";encrypt=false";
        driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver";
        break;
    }
    Properties props = new Properties();
    props.setProperty( "user", Const.NVL( space.environmentSubstitute( user ), "" ) );
    props.setProperty( "password",
      Const.NVL( Encr.decryptPasswordOptionallyEncrypted( space.environmentSubstitute( password ) ), "" ) );
    try {
      java.sql.Driver d = (java.sql.Driver) Class.forName( driver, true, CdcInputMeta.class.getClassLoader() )
        .getDeclaredConstructor().newInstance();
      try ( java.sql.Connection conn = d.connect( url, props );
            java.sql.ResultSet rs = conn.getMetaData().getColumns( c == Connector.MYSQL ? db : null, schema, table, null ) ) {
        List<CdcField> out = new ArrayList<>();
        while ( rs.next() ) {
          String name = rs.getString( "COLUMN_NAME" );
          int type = pdiType( rs.getInt( "DATA_TYPE" ), rs.getInt( "DECIMAL_DIGITS" ) );
          CdcField f = new CdcField( name, name, type );
          if ( type == ValueMetaInterface.TYPE_DATE ) {
            f.setFormat( "yyyy-MM-dd" );
          } else if ( type == ValueMetaInterface.TYPE_TIMESTAMP ) {
            f.setFormat( "yyyy-MM-dd HH:mm:ss.SSS" );
          }
          out.add( f );
        }
        if ( out.isEmpty() ) {
          throw new KettleException( "Table " + first + " was not found or has no columns" );
        }
        return out;
      }
    } catch ( KettleException e ) {
      throw e;
    } catch ( Exception e ) {
      throw new KettleException( "Unable to read the columns of " + first + ": " + e.getMessage(), e );
    }
  }

  /** microsoft.sql.Types.DATETIMEOFFSET: the SQL Server driver reports DATETIMEOFFSET with its own type code. */
  static final int SQLSERVER_DATETIMEOFFSET = -155;

  static int pdiType( int sqlType, int scale ) {
    switch ( sqlType ) {
      case java.sql.Types.TINYINT:
      case java.sql.Types.SMALLINT:
      case java.sql.Types.INTEGER:
      case java.sql.Types.BIGINT:
        return ValueMetaInterface.TYPE_INTEGER;
      case java.sql.Types.NUMERIC:
      case java.sql.Types.DECIMAL:
        return ValueMetaInterface.TYPE_BIGNUMBER;
      case java.sql.Types.REAL:
      case java.sql.Types.FLOAT:
      case java.sql.Types.DOUBLE:
        return ValueMetaInterface.TYPE_NUMBER;
      case java.sql.Types.BIT:
      case java.sql.Types.BOOLEAN:
        return ValueMetaInterface.TYPE_BOOLEAN;
      case java.sql.Types.DATE:
        return ValueMetaInterface.TYPE_DATE;
      case java.sql.Types.TIMESTAMP:
      case java.sql.Types.TIMESTAMP_WITH_TIMEZONE:
      case SQLSERVER_DATETIMEOFFSET:
        return ValueMetaInterface.TYPE_TIMESTAMP;
      case java.sql.Types.BINARY:
      case java.sql.Types.VARBINARY:
      case java.sql.Types.LONGVARBINARY:
      case java.sql.Types.BLOB:
        return ValueMetaInterface.TYPE_BINARY;
      default:
        return ValueMetaInterface.TYPE_STRING;
    }
  }

  public static ValueMetaInterface valueMeta( CdcField f, String origin ) throws KettlePluginException {
    ValueMetaInterface v = ValueMetaFactory.createValueMeta( f.getName(), f.getType() );
    if ( !Const.isEmpty( f.getFormat() ) ) {
      v.setConversionMask( f.getFormat() );
    }
    v.setOrigin( origin );
    return v;
  }

  @Override
  public void getFields( RowMetaInterface row, String origin, RowMetaInterface[] info, StepMeta nextStep,
                         VariableSpace space, Repository repository, IMetaStore metaStore )
    throws KettleStepException {
    row.clear();
    try {
      for ( CdcField f : fields ) {
        row.addValueMeta( valueMeta( f, origin ) );
      }
    } catch ( KettlePluginException e ) {
      throw new KettleStepException( e );
    }
    String[][] meta = { { operationField, "s" }, { tableField, "s" }, { timestampField, "t" }, { positionField, "s" } };
    for ( String[] m : meta ) {
      String name = space.environmentSubstitute( m[ 0 ] );
      if ( !Const.isEmpty( name ) ) {
        ValueMetaInterface v = "t".equals( m[ 1 ] ) ? new ValueMetaTimestamp( name ) : new ValueMetaString( name );
        v.setOrigin( origin );
        row.addValueMeta( v );
      }
    }
  }

  @Override
  public String getXML() {
    StringBuilder x = new StringBuilder();
    for ( Field f : settings() ) {
      String value = get( tag( f ) );
      x.append( "    " ).append( XMLHandler.addTagValue( tag( f ),
        secret( tag( f ) ) ? Encr.encryptPasswordIfNotUsingVariables( value ) : value ) );
    }
    x.append( "    <properties>" );
    for ( int i = 0; i < propertyNames.length; i++ ) {
      x.append( "<property>" ).append( XMLHandler.addTagValue( "name", propertyNames[ i ], false ) )
        .append( XMLHandler.addTagValue( "value", propertyValues[ i ], false ) ).append( "</property>" );
    }
    x.append( "</properties>" ).append( Const.CR ).append( "    <fields>" ).append( Const.CR );
    for ( CdcField f : fields ) {
      x.append( "      <field>" ).append( XMLHandler.addTagValue( "name", f.getName(), false ) )
        .append( XMLHandler.addTagValue( "column", f.getColumn(), false ) )
        .append( XMLHandler.addTagValue( "type", f.getTypeDesc(), false ) )
        .append( XMLHandler.addTagValue( "format", f.getFormat(), false ) ).append( "</field>" ).append( Const.CR );
    }
    x.append( "    </fields>" ).append( Const.CR );
    return x.toString();
  }

  @Override
  public void loadXML( Node stepnode, List<DatabaseMeta> databases, IMetaStore metaStore ) throws KettleXMLException {
    try {
      setDefault();
      for ( Field f : settings() ) {
        String value = XMLHandler.getTagValue( stepnode, tag( f ) );
        if ( value != null || XMLHandler.getSubNode( stepnode, tag( f ) ) != null ) {
          set( tag( f ), secret( tag( f ) ) ? Encr.decryptPasswordOptionallyEncrypted( value ) : value );
        }
      }
      Node props = XMLHandler.getSubNode( stepnode, "properties" );
      int pn = XMLHandler.countNodes( props, "property" );
      propertyNames = new String[ pn ];
      propertyValues = new String[ pn ];
      for ( int i = 0; i < pn; i++ ) {
        Node p = XMLHandler.getSubNodeByNr( props, "property", i );
        propertyNames[ i ] = XMLHandler.getTagValue( p, "name" );
        propertyValues[ i ] = XMLHandler.getTagValue( p, "value" );
      }
      Node fieldsNode = XMLHandler.getSubNode( stepnode, "fields" );
      int fn = XMLHandler.countNodes( fieldsNode, "field" );
      fields = new CdcField[ fn ];
      for ( int i = 0; i < fn; i++ ) {
        Node f = XMLHandler.getSubNodeByNr( fieldsNode, "field", i );
        CdcField field = new CdcField( XMLHandler.getTagValue( f, "name" ), XMLHandler.getTagValue( f, "column" ),
          ValueMetaInterface.TYPE_STRING );
        field.setTypeDesc( XMLHandler.getTagValue( f, "type" ) );
        field.setFormat( XMLHandler.getTagValue( f, "format" ) );
        fields[ i ] = field;
      }
    } catch ( Exception e ) {
      throw new KettleXMLException( "Unable to load the CDC Input step from XML", e );
    }
  }

  @Override
  public void saveRep( Repository rep, IMetaStore metaStore, ObjectId transId, ObjectId stepId ) throws KettleException {
    for ( Field f : settings() ) {
      String value = get( tag( f ) );
      rep.saveStepAttribute( transId, stepId, tag( f ),
        secret( tag( f ) ) ? Encr.encryptPasswordIfNotUsingVariables( value ) : value );
    }
    for ( int i = 0; i < propertyNames.length; i++ ) {
      rep.saveStepAttribute( transId, stepId, i, "property_name", propertyNames[ i ] );
      rep.saveStepAttribute( transId, stepId, i, "property_value", propertyValues[ i ] );
    }
    for ( int i = 0; i < fields.length; i++ ) {
      rep.saveStepAttribute( transId, stepId, i, "field_name", fields[ i ].getName() );
      rep.saveStepAttribute( transId, stepId, i, "field_column", fields[ i ].getColumn() );
      rep.saveStepAttribute( transId, stepId, i, "field_type", fields[ i ].getTypeDesc() );
      rep.saveStepAttribute( transId, stepId, i, "field_format", fields[ i ].getFormat() );
    }
  }

  @Override
  public void readRep( Repository rep, IMetaStore metaStore, ObjectId stepId, List<DatabaseMeta> databases )
    throws KettleException {
    setDefault();
    for ( Field f : settings() ) {
      String value = rep.getStepAttributeString( stepId, tag( f ) );
      if ( value != null ) {
        set( tag( f ), secret( tag( f ) ) ? Encr.decryptPasswordOptionallyEncrypted( value ) : value );
      }
    }
    int pn = rep.countNrStepAttributes( stepId, "property_name" );
    propertyNames = new String[ pn ];
    propertyValues = new String[ pn ];
    for ( int i = 0; i < pn; i++ ) {
      propertyNames[ i ] = rep.getStepAttributeString( stepId, i, "property_name" );
      propertyValues[ i ] = rep.getStepAttributeString( stepId, i, "property_value" );
    }
    int fn = rep.countNrStepAttributes( stepId, "field_name" );
    fields = new CdcField[ fn ];
    for ( int i = 0; i < fn; i++ ) {
      CdcField field = new CdcField( rep.getStepAttributeString( stepId, i, "field_name" ),
        rep.getStepAttributeString( stepId, i, "field_column" ), ValueMetaInterface.TYPE_STRING );
      field.setTypeDesc( rep.getStepAttributeString( stepId, i, "field_type" ) );
      field.setFormat( rep.getStepAttributeString( stepId, i, "field_format" ) );
      fields[ i ] = field;
    }
  }

  @Override
  public void check( List<CheckResultInterface> remarks, TransMeta transMeta, StepMeta stepMeta, RowMetaInterface prev,
                     String[] input, String[] output, RowMetaInterface info, VariableSpace space, Repository repository,
                     IMetaStore metaStore ) {
    try {
      debeziumProperties( space );
      remarks.add( new CheckResult( CheckResultInterface.TYPE_RESULT_OK, "The CDC connection is configured", stepMeta ) );
    } catch ( KettleException e ) {
      remarks.add( new CheckResult( CheckResultInterface.TYPE_RESULT_ERROR, e.getSuperMessage(), stepMeta ) );
    }
  }

  @Override
  public StepInterface getStep( StepMeta stepMeta, StepDataInterface data, int copyNr, TransMeta transMeta, Trans trans ) {
    return new CdcInput( stepMeta, data, copyNr, transMeta, trans );
  }

  @Override
  public StepDataInterface getStepData() {
    return new CdcInputData();
  }

  @Override
  public String getDialogClassName() {
    return "com.crosswalkdata.di.ui.trans.steps.cdc.CdcInputDialog";
  }

  public CdcField[] getFields() { return fields; }
  public void setFields( CdcField[] v ) { fields = v == null ? new CdcField[ 0 ] : v; }
  public String[] getPropertyNames() { return propertyNames; }
  public String[] getPropertyValues() { return propertyValues; }
  public void setProperties( String[] names, String[] values ) {
    propertyNames = names;
    propertyValues = values;
  }
}
