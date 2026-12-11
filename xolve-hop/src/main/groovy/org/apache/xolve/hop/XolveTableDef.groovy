package org.apache.xolve.hop

import org.apache.hop.metadata.api.HopMetadataProperty

/** a table an XolveQuery transform's SQL can name: Parquet (or ORC) files at a path */
class XolveTableDef {
    @HopMetadataProperty(key = 'name')
    String name

    @HopMetadataProperty(key = 'path')
    String path

    XolveTableDef() {}

    XolveTableDef(String name, String path) { this.name = name; this.path = path }

    XolveTableDef(XolveTableDef t) { this(t.name, t.path) }
}
