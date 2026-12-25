package com.adaptivescale.rosetta.common.models;

public class DriverInfo {

  private String name;
  private String link;
  // True for the drivers that are packaged into the *-with-drivers downloads.
  private boolean bundled;
  private String dbType;

  public String getName() {
    return name;
  }

  public String getLink() {
    return link;
  }

  public boolean isBundled() {
    return bundled;
  }

  /** The dbType of the connections this driver is for; null when the list does not say. */
  public String getDbType() {
    return dbType;
  }
}
