package com.adaptivescale.rosetta.common.models;

public class DriverInfo {

  private String name;
  private String link;
  // True for the drivers that are packaged into the *-with-drivers downloads.
  private boolean bundled;

  public String getName() {
    return name;
  }

  public String getLink() {
    return link;
  }

  public boolean isBundled() {
    return bundled;
  }
}
