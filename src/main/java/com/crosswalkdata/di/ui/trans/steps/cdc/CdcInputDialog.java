package com.crosswalkdata.di.ui.trans.steps.cdc;

import com.crosswalkdata.di.trans.steps.cdc.CdcField;
import com.crosswalkdata.di.trans.steps.cdc.CdcInputMeta;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CCombo;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.events.ModifyListener;
import org.eclipse.swt.events.ShellAdapter;
import org.eclipse.swt.events.ShellEvent;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;
import org.eclipse.swt.widgets.Text;
import org.pentaho.di.core.Const;
import org.pentaho.di.core.row.value.ValueMetaFactory;
import org.pentaho.di.i18n.BaseMessages;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.trans.step.BaseStepMeta;
import org.pentaho.di.trans.step.StepDialogInterface;
import org.pentaho.di.ui.core.PropsUI;
import org.pentaho.di.ui.core.dialog.ErrorDialog;
import org.pentaho.di.ui.core.widget.ColumnInfo;
import org.pentaho.di.ui.core.widget.PasswordTextVar;
import org.pentaho.di.ui.core.widget.TableView;
import org.pentaho.di.ui.core.widget.TextVar;
import org.pentaho.di.ui.trans.step.BaseStepDialog;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Settings dialog of the "CDC Input (Debezium)" step. */
public class CdcInputDialog extends BaseStepDialog implements StepDialogInterface {

  private static final Class<?> PKG = CdcInputMeta.class;
  private final CdcInputMeta input;
  private ModifyListener lsMod;
  /** Setting tag → widget (TextVar or CCombo). */
  private final Map<String, Control> widgets = new LinkedHashMap<>();
  private TableView wFields;
  private TableView wProperties;

  public CdcInputDialog( Shell parent, Object in, TransMeta transMeta, String stepname ) {
    super( parent, (BaseStepMeta) in, transMeta, stepname );
    input = (CdcInputMeta) in;
  }

  private static String msg( String key ) {
    return BaseMessages.getString( PKG, key );
  }

  @Override
  public String open() {
    Shell parent = getParent();
    Display display = parent.getDisplay();
    shell = new Shell( parent, SWT.DIALOG_TRIM | SWT.RESIZE | SWT.MIN | SWT.MAX );
    props.setLook( shell );
    setShellImage( shell, input );
    lsMod = e -> input.setChanged();
    changed = input.hasChanged();
    FormLayout layout = new FormLayout();
    layout.marginWidth = Const.FORM_MARGIN;
    layout.marginHeight = Const.FORM_MARGIN;
    shell.setLayout( layout );
    shell.setText( msg( "CdcInputDialog.Shell.Title" ) );
    int margin = Const.MARGIN;

    FormRows top = new FormRows( shell, props, null );
    wStepname = top.row( msg( "System.Label.StepName" ), new Text( shell, SWT.SINGLE | SWT.LEFT | SWT.BORDER ) );
    wStepname.setText( stepname );
    wStepname.addModifyListener( lsMod );

    wOK = new Button( shell, SWT.PUSH );
    wOK.setText( msg( "System.Button.OK" ) );
    wGet = new Button( shell, SWT.PUSH );
    wGet.setText( msg( "System.Button.GetFields" ) );
    wCancel = new Button( shell, SWT.PUSH );
    wCancel.setText( msg( "System.Button.Cancel" ) );
    setButtonPositions( new Button[] { wOK, wGet, wCancel }, margin, null );

    CTabFolder tabs = new CTabFolder( shell, SWT.BORDER );
    props.setLook( tabs, PropsUI.WIDGET_STYLE_TAB );
    FormData fdTabs = new FormData();
    fdTabs.left = new FormAttachment( 0, 0 );
    fdTabs.right = new FormAttachment( 100, 0 );
    fdTabs.top = new FormAttachment( wStepname, margin * 2 );
    fdTabs.bottom = new FormAttachment( wOK, -margin * 2 );
    tabs.setLayoutData( fdTabs );

    Composite connection = tab( tabs, "CdcInputDialog.Tab.Connection" );
    FormRows c = new FormRows( connection, props, null );
    combo( c, connection, "connector", "CdcInputDialog.Connector.Label", new String[] { "POSTGRES", "MYSQL", "SQLSERVER" } );
    text( c, connection, "host", "CdcInputDialog.Host.Label", false );
    text( c, connection, "port", "CdcInputDialog.Port.Label", false );
    text( c, connection, "database", "CdcInputDialog.Database.Label", false );
    text( c, connection, "user", "CdcInputDialog.User.Label", false );
    text( c, connection, "password", "CdcInputDialog.Password.Label", true );
    text( c, connection, "tables", "CdcInputDialog.Tables.Label", false );

    Composite capture = tab( tabs, "CdcInputDialog.Tab.Capture" );
    FormRows k = new FormRows( capture, props, null );
    combo( k, capture, "snapshot_mode", "CdcInputDialog.Snapshot.Label", new String[] { "INITIAL", "NO_DATA", "ALWAYS", "INITIAL_ONLY" } )
      .setToolTipText( msg( "CdcInputDialog.Snapshot.Tooltip" ) );
    text( k, capture, "offset_file", "CdcInputDialog.OffsetFile.Label", false );
    text( k, capture, "idle_seconds", "CdcInputDialog.Idle.Label", false );
    text( k, capture, "max_events", "CdcInputDialog.MaxEvents.Label", false );
    text( k, capture, "slot_name", "CdcInputDialog.SlotName.Label", false );
    text( k, capture, "publication_name", "CdcInputDialog.Publication.Label", false );
    text( k, capture, "server_id", "CdcInputDialog.ServerId.Label", false );
    text( k, capture, "operation_field", "CdcInputDialog.OpField.Label", false );
    text( k, capture, "table_field", "CdcInputDialog.TableField.Label", false );
    text( k, capture, "timestamp_field", "CdcInputDialog.TsField.Label", false );
    text( k, capture, "position_field", "CdcInputDialog.PositionField.Label", false );

    Composite fieldsTab = tab( tabs, "CdcInputDialog.Tab.Fields" );
    wFields = table( fieldsTab, new ColumnInfo[] {
      new ColumnInfo( msg( "CdcInputDialog.Fields.Name" ), ColumnInfo.COLUMN_TYPE_TEXT, false ),
      new ColumnInfo( msg( "CdcInputDialog.Fields.Column" ), ColumnInfo.COLUMN_TYPE_TEXT, false ),
      new ColumnInfo( msg( "CdcInputDialog.Fields.Type" ), ColumnInfo.COLUMN_TYPE_CCOMBO, ValueMetaFactory.getValueMetaNames(), true ),
      new ColumnInfo( msg( "CdcInputDialog.Fields.Format" ), ColumnInfo.COLUMN_TYPE_FORMAT, 3 ) }, input.getFields().length );

    Composite advanced = tab( tabs, "CdcInputDialog.Tab.Advanced" );
    wProperties = table( advanced, new ColumnInfo[] {
      new ColumnInfo( msg( "CdcInputDialog.Properties.Name" ), ColumnInfo.COLUMN_TYPE_TEXT, false ),
      new ColumnInfo( msg( "CdcInputDialog.Properties.Value" ), ColumnInfo.COLUMN_TYPE_TEXT, false ) },
      input.getPropertyNames().length );

    tabs.setSelection( 0 );
    wOK.addListener( SWT.Selection, e -> ok() );
    wGet.addListener( SWT.Selection, e -> getFields() );
    wCancel.addListener( SWT.Selection, e -> cancel() );
    shell.addShellListener( new ShellAdapter() {
      @Override
      public void shellClosed( ShellEvent e ) {
        cancel();
      }
    } );
    populate();
    setSize();
    input.setChanged( changed );
    shell.open();
    while ( !shell.isDisposed() ) {
      if ( !display.readAndDispatch() ) {
        display.sleep();
      }
    }
    return stepname;
  }

  private Composite tab( CTabFolder folder, String key ) {
    CTabItem item = new CTabItem( folder, SWT.NONE );
    item.setText( msg( key ) );
    Composite comp = new Composite( folder, SWT.NONE );
    props.setLook( comp );
    FormLayout fl = new FormLayout();
    fl.marginWidth = Const.FORM_MARGIN;
    fl.marginHeight = Const.FORM_MARGIN;
    comp.setLayout( fl );
    item.setControl( comp );
    return comp;
  }

  private void text( FormRows rows, Composite parent, String setting, String label, boolean secret ) {
    TextVar t = secret ? new PasswordTextVar( transMeta, parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER )
      : new TextVar( transMeta, parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER );
    rows.row( msg( label ), t );
    t.addModifyListener( lsMod );
    widgets.put( setting, t );
  }

  private CCombo combo( FormRows rows, Composite parent, String setting, String label, String[] items ) {
    CCombo cc = rows.row( msg( label ), new CCombo( parent, SWT.BORDER | SWT.READ_ONLY ) );
    cc.setItems( items );
    cc.addModifyListener( lsMod );
    widgets.put( setting, cc );
    return cc;
  }

  private TableView table( Composite parent, ColumnInfo[] columns, int rows ) {
    TableView t = new TableView( transMeta, parent, SWT.BORDER | SWT.FULL_SELECTION | SWT.MULTI, columns,
      Math.max( 1, rows ), lsMod, props );
    FormData fd = new FormData();
    fd.left = new FormAttachment( 0, 0 );
    fd.right = new FormAttachment( 100, 0 );
    fd.top = new FormAttachment( 0, 0 );
    fd.bottom = new FormAttachment( 100, 0 );
    t.setLayoutData( fd );
    return t;
  }

  private static String getText( Control c ) {
    return c instanceof CCombo ? ( (CCombo) c ).getText() : ( (TextVar) c ).getText();
  }

  private static void setText( Control c, String v ) {
    if ( c instanceof CCombo ) {
      ( (CCombo) c ).setText( v );
    } else {
      ( (TextVar) c ).setText( v );
    }
  }

  private void populate() {
    wStepname.selectAll();
    widgets.forEach( ( k, c ) -> setText( c, Const.NVL( input.get( k ), "" ) ) );
    showFields( input.getFields() );
    wProperties.removeAll();
    for ( int i = 0; i < input.getPropertyNames().length; i++ ) {
      wProperties.add( Const.NVL( input.getPropertyNames()[ i ], "" ), Const.NVL( input.getPropertyValues()[ i ], "" ) );
    }
    wProperties.removeEmptyRows();
    wProperties.setRowNums();
    wProperties.optWidth( true );
  }

  private void showFields( CdcField[] fields ) {
    wFields.removeAll();
    for ( CdcField f : fields ) {
      wFields.add( Const.NVL( f.getName(), "" ), Const.NVL( f.getColumn(), "" ), f.getTypeDesc(), Const.NVL( f.getFormat(), "" ) );
    }
    wFields.removeEmptyRows();
    wFields.setRowNums();
    wFields.optWidth( true );
  }

  private void getInfo( CdcInputMeta meta ) {
    widgets.forEach( ( k, c ) -> meta.set( k, getText( c ) ) );
    List<CdcField> fields = new ArrayList<>();
    for ( int i = 0; i < wFields.nrNonEmpty(); i++ ) {
      TableItem t = wFields.getNonEmpty( i );
      CdcField f = new CdcField( t.getText( 1 ), t.getText( 2 ), 0 );
      f.setTypeDesc( t.getText( 3 ) );
      f.setFormat( t.getText( 4 ) );
      fields.add( f );
    }
    meta.setFields( fields.toArray( new CdcField[ 0 ] ) );
    List<String> names = new ArrayList<>();
    List<String> values = new ArrayList<>();
    for ( int i = 0; i < wProperties.nrNonEmpty(); i++ ) {
      names.add( wProperties.getNonEmpty( i ).getText( 1 ) );
      values.add( wProperties.getNonEmpty( i ).getText( 2 ) );
    }
    meta.setProperties( names.toArray( new String[ 0 ] ), values.toArray( new String[ 0 ] ) );
  }

  /** Lists the columns of the first configured table, read over JDBC. */
  private void getFields() {
    try {
      // Get fields connects to the database to read a table's columns, so it needs the license like a run.
      com.crosswalkdata.di.trans.steps.cdc.PluginLicense.require( wStepname.getText() );
    } catch ( Exception e ) {
      new ErrorDialog( shell, msg( "CdcInputDialog.Shell.Title" ), e.getMessage(), e );
      return;
    }
    CdcInputMeta meta = new CdcInputMeta();
    meta.setDefault();
    getInfo( meta );
    try {
      showFields( meta.describeFirstTable( transMeta ).toArray( new CdcField[ 0 ] ) );
      input.setChanged();
    } catch ( Exception e ) {
      new ErrorDialog( shell, msg( "CdcInputDialog.Shell.Title" ), msg( "CdcInputDialog.GetFields.Error" ), e );
    }
  }

  private void ok() {
    if ( Const.isEmpty( wStepname.getText() ) ) {
      return;
    }
    stepname = wStepname.getText();
    getInfo( input );
    input.setChanged();
    dispose();
  }

  private void cancel() {
    stepname = null;
    input.setChanged( changed );
    dispose();
  }
}
