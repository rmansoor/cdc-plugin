package com.crosswalkdata.di.trans.steps.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

/**
 * Parses Debezium change events (JSON with schemas) into typed Java values. Column values are interpreted from their
 * Debezium/Connect schema: exact decimals ({@code decimal.handling.mode=string}), dates and naive timestamps as
 * wall-clock values in the JVM time zone, zoned timestamps as exact instants, binary from base64.
 */
public final class ChangeEvents {

  static final ObjectMapper JSON = new ObjectMapper()
    .setNodeFactory( JsonNodeFactory.withExactBigDecimals( true ) );

  /** The kind of change, as emitted in the operation field. */
  public enum Operation {
    INSERT, UPDATE, DELETE, SNAPSHOT, TRUNCATE;

    static Operation of( String code ) {
      switch ( code == null ? "" : code ) {
        case "c": return INSERT;
        case "u": return UPDATE;
        case "d": return DELETE;
        case "r": return SNAPSHOT;
        case "t": return TRUNCATE;
        default: throw new IllegalArgumentException( "Unknown Debezium operation '" + code + "'" );
      }
    }
  }

  /** One change: the operation, the table, commit time, source position and the row's column values. */
  public static final class Event {
    public final Operation operation;
    public final String table;
    public final Instant committedAt;
    public final String position;
    /** Column values of the new row (the old row for a delete); natural Java types; null for SQL NULL. */
    public final Map<String, Object> values;

    Event( Operation operation, String table, Instant committedAt, String position, Map<String, Object> values ) {
      this.operation = operation;
      this.table = table;
      this.committedAt = committedAt;
      this.position = position;
      this.values = values;
    }

    /** A column value, matched exactly or case-insensitively. */
    public Object get( String column ) {
      if ( values.containsKey( column ) ) {
        return values.get( column );
      }
      for ( Map.Entry<String, Object> e : values.entrySet() ) {
        if ( e.getKey().equalsIgnoreCase( column ) ) {
          return e.getValue();
        }
      }
      return null;
    }
  }

  private ChangeEvents() {
  }

  public static Event parse( String json, ZoneId zone ) throws IOException {
    JsonNode root = JSON.readTree( json );
    JsonNode payload = root.has( "payload" ) ? root.path( "payload" ) : root;
    JsonNode schema = root.path( "schema" );
    if ( !payload.hasNonNull( "op" ) ) {
      return null; // not a row change: a schema change, heartbeat or transaction marker
    }
    Operation op = Operation.of( payload.path( "op" ).asText( null ) );
    JsonNode source = payload.path( "source" );
    // PostgreSQL and SQL Server name the schema; MySQL has none, so its database names the table (shop.customers)
    String schemaName = source.hasNonNull( "schema" ) ? text( source.path( "schema" ) ) : text( source.path( "db" ) );
    String tableName = text( source.path( "table" ) );
    String table = schemaName == null ? tableName : schemaName + "." + tableName;
    Instant committed = source.hasNonNull( "ts_ms" ) ? Instant.ofEpochMilli( source.path( "ts_ms" ).asLong() ) : null;

    boolean useBefore = op == Operation.DELETE;
    String image = useBefore ? "before" : "after";
    JsonNode row = payload.path( image );
    Map<String, JsonNode> columnSchemas = columnSchemas( schema, image );
    Map<String, Object> values = new HashMap<>();
    if ( row.isObject() ) {
      row.fields().forEachRemaining( e -> values.put( e.getKey(), value( e.getValue(), columnSchemas.get( e.getKey() ), zone ) ) );
    }
    return new Event( op, table, committed, position( source ), values );
  }

  /** The schemas of the columns in the "before" or "after" struct, by column name. */
  private static Map<String, JsonNode> columnSchemas( JsonNode schema, String image ) {
    Map<String, JsonNode> out = new HashMap<>();
    for ( JsonNode struct : schema.path( "fields" ) ) {
      if ( image.equals( struct.path( "field" ).asText() ) ) {
        for ( JsonNode column : struct.path( "fields" ) ) {
          out.put( column.path( "field" ).asText(), column );
        }
      }
    }
    return out;
  }

  /** Converts one JSON column value using its schema. */
  static Object value( JsonNode node, JsonNode schema, ZoneId zone ) {
    if ( node == null || node.isNull() || node.isMissingNode() ) {
      return null;
    }
    String type = schema == null ? "" : schema.path( "type" ).asText( "" );
    String name = schema == null ? "" : schema.path( "name" ).asText( "" );
    switch ( name ) {
      case "io.debezium.time.Date":
      case "org.apache.kafka.connect.data.Date":
        return java.util.Date.from( LocalDate.ofEpochDay( node.asLong() ).atStartOfDay( zone ).toInstant() );
      case "io.debezium.time.Timestamp":
      case "org.apache.kafka.connect.data.Timestamp":
        return wallClock( node.asLong() * 1_000_000L, zone );
      case "io.debezium.time.MicroTimestamp":
        return wallClock( node.asLong() * 1_000L, zone );
      case "io.debezium.time.NanoTimestamp":
        return wallClock( node.asLong(), zone );
      case "io.debezium.time.ZonedTimestamp":
        return java.sql.Timestamp.from( OffsetDateTime.parse( node.asText() ).toInstant() );
      case "io.debezium.time.Time":
      case "org.apache.kafka.connect.data.Time":
        return LocalTime.ofNanoOfDay( node.asLong() * 1_000_000L ).toString();
      case "io.debezium.time.MicroTime":
        return LocalTime.ofNanoOfDay( node.asLong() * 1_000L ).toString();
      case "io.debezium.time.NanoTime":
        return LocalTime.ofNanoOfDay( node.asLong() ).toString();
      case "io.debezium.time.ZonedTime":
        return node.asText();
      case "io.debezium.data.VariableScaleDecimal":
        return node.isObject() ? new BigDecimal( new java.math.BigInteger( Base64.getDecoder().decode(
          node.path( "value" ).asText() ) ), node.path( "scale" ).asInt() ) : new BigDecimal( node.asText() );
      default:
        break;
    }
    switch ( type ) {
      case "int8":
      case "int16":
      case "int32":
      case "int64":
        return node.asLong();
      case "float":
      case "float32":
      case "float64":
      case "double":
        return node.asDouble();
      case "boolean":
        return node.asBoolean();
      case "bytes":
        return "org.apache.kafka.connect.data.Decimal".equals( name ) ? new BigDecimal( node.asText() )
          : Base64.getDecoder().decode( node.asText() );
      case "string":
        return "org.apache.kafka.connect.data.Decimal".equals( name ) ? new BigDecimal( node.asText() ) : node.asText();
      default:
        if ( node.isNumber() ) {
          return node.isIntegralNumber() ? (Object) node.asLong() : node.decimalValue();
        }
        return node.isValueNode() ? node.asText() : node.toString();
    }
  }

  /** A naive timestamp (wall clock encoded as if UTC) interpreted in the given zone, as PDI does for databases. */
  private static java.sql.Timestamp wallClock( long nanosSinceEpoch, ZoneId zone ) {
    long seconds = Math.floorDiv( nanosSinceEpoch, 1_000_000_000L );
    int nanos = (int) Math.floorMod( nanosSinceEpoch, 1_000_000_000L );
    LocalDateTime local = LocalDateTime.ofEpochSecond( seconds, nanos, ZoneOffset.UTC );
    return java.sql.Timestamp.from( local.atZone( zone ).toInstant() );
  }

  /** A readable source position: the WAL LSN (PostgreSQL), binlog file:position (MySQL) or change LSN (SQL Server). */
  private static String position( JsonNode source ) {
    if ( source.hasNonNull( "lsn" ) ) {
      long lsn = source.path( "lsn" ).asLong();
      return String.format( "%X/%X", lsn >>> 32, lsn & 0xFFFFFFFFL );
    }
    if ( source.hasNonNull( "file" ) ) {
      return source.path( "file" ).asText() + ":" + source.path( "pos" ).asText();
    }
    if ( source.hasNonNull( "change_lsn" ) ) {
      return source.path( "change_lsn" ).asText();
    }
    return null;
  }

  private static String text( JsonNode n ) {
    return n == null || n.isNull() || n.isMissingNode() ? null : n.asText();
  }
}
