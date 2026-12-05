package com.crosswalkdata.di.trans.steps.cdc;

import org.pentaho.di.core.injection.Injection;
import org.pentaho.di.core.row.ValueMetaInterface;
import org.pentaho.di.core.row.value.ValueMetaFactory;

/** An output field: a source column and the PDI type it becomes. */
public class CdcField implements Cloneable {

  @Injection( name = "FIELD_NAME", group = "FIELDS" ) private String name;
  @Injection( name = "FIELD_COLUMN", group = "FIELDS" ) private String column;
  private int type = ValueMetaInterface.TYPE_STRING;
  @Injection( name = "FIELD_FORMAT", group = "FIELDS" ) private String format;

  public CdcField() {
  }

  public CdcField( String name, String column, int type ) {
    this.name = name;
    this.column = column;
    this.type = type;
  }

  public String getName() { return name; }
  public void setName( String v ) { name = v; }
  public String getColumn() { return column; }
  public void setColumn( String v ) { column = v; }
  public int getType() { return type; }
  public void setType( int v ) { type = v; }
  public String getFormat() { return format; }
  public void setFormat( String v ) { format = v; }

  /** The source column; defaults to the field name. */
  public String effectiveColumn() {
    return column == null || column.trim().isEmpty() ? name : column.trim();
  }

  public String getTypeDesc() {
    return ValueMetaFactory.getValueMetaName( type );
  }

  @Injection( name = "FIELD_TYPE", group = "FIELDS" )
  public void setTypeDesc( String desc ) {
    int id = ValueMetaFactory.getIdForValueMeta( desc );
    type = id == ValueMetaInterface.TYPE_NONE ? ValueMetaInterface.TYPE_STRING : id;
  }

  @Override
  public CdcField clone() {
    try {
      return (CdcField) super.clone();
    } catch ( CloneNotSupportedException e ) {
      throw new IllegalStateException( e );
    }
  }
}
