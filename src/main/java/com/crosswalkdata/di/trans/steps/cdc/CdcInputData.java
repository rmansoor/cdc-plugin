package com.crosswalkdata.di.trans.steps.cdc;

import org.pentaho.di.core.row.RowMetaInterface;
import org.pentaho.di.trans.step.BaseStepData;
import org.pentaho.di.trans.step.StepDataInterface;

import java.time.ZoneId;
import java.util.Properties;

/** Run-time state of one copy of the CDC Input step. */
public class CdcInputData extends BaseStepData implements StepDataInterface {
  Properties properties;
  RowMetaInterface outputRowMeta;
  ZoneId zone;
  CdcEngine engine;
  long idleMillis;
  long maxEvents;
  long events;
  long lastActivity;
  /** Commit the position when the whole transformation succeeded (idle timeout set), else per batch. */
  boolean commitAtEnd;
}
