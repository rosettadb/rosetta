package com.adaptivescale.rosetta.ddl.test;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.ddl.targets.ColumnDataTypeName;
import com.adaptivescale.rosetta.ddl.targets.SizedTypeName;
import com.adaptivescale.rosetta.ddl.targets.db2.decorators.DB2ColumnTypeName;
import com.adaptivescale.rosetta.ddl.targets.kinetica.KineticaDDLGenerator;
import com.adaptivescale.rosetta.ddl.targets.kinetica.decorators.KineticaColumnTypeName;
import com.adaptivescale.rosetta.ddl.targets.mysql.decorators.MySqlColumnTypeName;
import com.adaptivescale.rosetta.ddl.targets.oracle.decorators.OracleColumnTypeName;
import com.adaptivescale.rosetta.ddl.targets.postgres.decorators.PostgresColumnTypeName;
import com.adaptivescale.rosetta.ddl.targets.redshift.decorators.RedshiftColumnTypeName;
import com.adaptivescale.rosetta.ddl.targets.snowflake.decorators.SnowflakeColumnTypeName;
import com.adaptivescale.rosetta.ddl.targets.sqlserver.decorators.SQLServerColumnTypeName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Precision, scale and length must reach the generated DDL for every target.
 * "No limit" is how drivers report an unlimited column (a size of zero or a huge number).
 */
public class ColumnSizeTest {

    private static final int NO_LIMIT = 2147483647;

    @Test
    public void rulesOfTheSharedSizing() {
        SizedTypeName sizes = new SizedTypeName()
                .decimal(38, 10, "(38,10)", "decimal")
                .length(100, "(max)", "varchar");

        assertEquals("decimal(12,3)", sizes.nameForColumn(column("decimal", 12, 3)));
        assertEquals("DECIMAL(12)", sizes.nameForColumn(column("DECIMAL", 12, 0)));
        // the scale is cut to what the database accepts, and never exceeds the precision
        assertEquals("decimal(30,10)", sizes.nameForColumn(column("decimal", 30, 20)));
        assertEquals("decimal(4,4)", sizes.nameForColumn(column("decimal", 4, 9)));
        // no usable precision: the target's own "without size" form
        assertEquals("decimal(38,10)", sizes.nameForColumn(column("decimal", 0, 0)));
        assertEquals("decimal(38,10)", sizes.nameForColumn(column("decimal", 131089, 0)));
        assertEquals("varchar(50)", sizes.nameForColumn(column("varchar", 50, 0)));
        assertEquals("varchar(max)", sizes.nameForColumn(column("varchar", NO_LIMIT, 0)));
        // a type without a rule is left alone
        assertEquals("integer", sizes.nameForColumn(column("integer", 10, 0)));
    }

    @Test
    public void aColumnWithoutUsableSizeCanBecomeAnotherType() {
        SizedTypeName sizes = new SizedTypeName()
                .lengthOrType(100, "text", Column::getPrecision, "varchar");

        assertEquals("varchar(50)", sizes.nameForColumn(column("varchar", 50, 0)));
        assertEquals("varchar(100)", sizes.nameForColumn(column("varchar", 100, 0)));
        assertEquals("text", sizes.nameForColumn(column("varchar", 101, 0)));
        assertEquals("text", sizes.nameForColumn(column("varchar", 0, 0)));
        assertEquals("text", sizes.nameForColumn(column("varchar", NO_LIMIT, 0)));
        // the replacement follows the case the model is written in
        assertEquals("TEXT", sizes.nameForColumn(column("VARCHAR", NO_LIMIT, 0)));
        assertEquals("", sizes.sizeFor(column("varchar", NO_LIMIT, 0)));
    }

    @Test
    public void postgres() {
        ColumnDataTypeName names = new PostgresColumnTypeName();
        assertEquals("numeric(12,3)", names.nameForColumn(column("numeric", 12, 3)));
        assertEquals("numeric", names.nameForColumn(column("numeric", 131089, 0)));
        assertEquals("varchar(50)", names.nameForColumn(column("varchar", 50, 0)));
        assertEquals("varchar", names.nameForColumn(column("varchar", NO_LIMIT, 0)));
        assertEquals("character(3)", names.nameForColumn(column("character", 3, 0)));
        assertEquals("bit(8)", names.nameForColumn(column("bit", 8, 0)));
        assertEquals("int4", names.nameForColumn(column("int4", 10, 0)));
    }

    @Test
    public void mysql() {
        ColumnDataTypeName names = new MySqlColumnTypeName();
        assertEquals("DECIMAL(12,3)", names.nameForColumn(column("DECIMAL", 12, 3)));
        assertEquals("decimal(65,30)", names.nameForColumn(column("decimal", 131089, 0)));
        assertEquals("varchar(50)", names.nameForColumn(column("varchar", 50, 0)));
        assertEquals("varchar(16383)", names.nameForColumn(column("varchar", 16383, 0)));
        // without a length, or longer than MySQL accepts: TEXT, which is also what keeps a
        // table with several such columns inside MySQL's row size limit
        assertEquals("text", names.nameForColumn(column("varchar", NO_LIMIT, 0)));
        assertEquals("text", names.nameForColumn(column("varchar", 16384, 0)));
        assertEquals("text", names.nameForColumn(column("varchar", 0, 0)));
        assertEquals("char(3)", names.nameForColumn(column("char", 3, 0)));
        assertEquals("bit(8)", names.nameForColumn(column("bit", 8, 0)));
        assertEquals("int", names.nameForColumn(column("int", 10, 0)));
    }

    @Test
    public void sqlServer() {
        ColumnDataTypeName names = new SQLServerColumnTypeName();
        assertEquals("decimal(12,3)", names.nameForColumn(column("decimal", 12, 3)));
        assertEquals("decimal(38,18)", names.nameForColumn(column("decimal", 131089, 0)));
        assertEquals("varchar(50)", names.nameForColumn(column("varchar", 50, 0)));
        assertEquals("varchar(max)", names.nameForColumn(column("varchar", NO_LIMIT, 0)));
        assertEquals("nchar(5)", names.nameForColumn(column("nchar", 5, 0)));
        assertEquals("int", names.nameForColumn(column("int", 10, 0)));
    }

    @Test
    public void oracle() {
        ColumnDataTypeName names = new OracleColumnTypeName();
        assertEquals("NUMBER(10,2)", names.nameForColumn(column("NUMBER", 10, 2)));
        assertEquals("number", names.nameForColumn(column("number", 0, -127)));
        assertEquals("varchar2(50)", names.nameForColumn(column("varchar2", 50, 0)));
        assertEquals("varchar2(4000)", names.nameForColumn(column("varchar2", NO_LIMIT, 0)));
    }

    @Test
    public void snowflakeRedshiftDb2AndKinetica() {
        assertEquals("NUMBER(38,2)", new SnowflakeColumnTypeName().nameForColumn(column("NUMBER", 38, 2)));
        assertEquals("number(38,18)", new SnowflakeColumnTypeName().nameForColumn(column("number", 131089, 0)));
        assertEquals("varchar(65535)", new RedshiftColumnTypeName().nameForColumn(column("varchar", 65535, 0)));
        assertEquals("numeric(18,4)", new RedshiftColumnTypeName().nameForColumn(column("numeric", 18, 4)));
        assertEquals("decimal(12,3)", new DB2ColumnTypeName().nameForColumn(column("decimal", 12, 3)));
        assertEquals("decimal(31,15)", new DB2ColumnTypeName().nameForColumn(column("decimal", 131089, 0)));
        assertEquals("decimal(10,2)", new KineticaColumnTypeName().nameForColumn(column("decimal", 10, 2)));
    }

    @Test
    public void kineticaDecimals() {
        ColumnDataTypeName names = new KineticaColumnTypeName();
        assertEquals("decimal(28,2)", names.nameForColumn(column("decimal", 28, 2)));
        // more digits than Kinetica has: its widest decimal
        assertEquals("decimal(28)", names.nameForColumn(column("decimal", 38, 0)));
        assertEquals("decimal(28,9)", names.nameForColumn(column("decimal", 38, 9)));
        // a decimal without a limit (Oracle NUMBER reports 0, Postgres NUMERIC 131089): DOUBLE
        assertEquals("double", names.nameForColumn(column("decimal", 0, -127)));
        assertEquals("double", names.nameForColumn(column("decimal", 131089, 0)));
        assertEquals("DOUBLE", names.nameForColumn(column("DECIMAL", 0, 0)));
    }

    @Test
    public void kineticaCreateTableWithoutItsForeignKeys() {
        String statement = "\nCREATE TABLE \"shop\".\"child\"(\"id\" integer NOT NULL , \"parent_id\" integer, "
                + "PRIMARY KEY (\"id\"), FOREIGN KEY (\"parent_id\") REFERENCES \"shop\".\"parent\" (\"id\") AS \"child_parent_id_fkey\")";

        assertEquals(java.util.List.of(
                        "FOREIGN KEY (\"parent_id\") REFERENCES \"shop\".\"parent\" (\"id\") AS \"child_parent_id_fkey\""),
                KineticaDDLGenerator.foreignKeysInCreateTable(statement));
        assertEquals("\nCREATE TABLE \"shop\".\"child\"(\"id\" integer NOT NULL , \"parent_id\" integer, "
                        + "PRIMARY KEY (\"id\"))",
                KineticaDDLGenerator.createTableWithoutForeignKeys(statement));

        // statements that are not CREATE TABLE, or have no foreign key, are left alone
        String alter = "ALTER TABLE \"shop\".\"child\" ADD FOREIGN KEY (\"parent_id\") REFERENCES \"shop\".\"parent\" (\"id\") AS \"fk\"";
        assertEquals(java.util.List.of(), KineticaDDLGenerator.foreignKeysInCreateTable(alter));
        assertEquals(alter, KineticaDDLGenerator.createTableWithoutForeignKeys(alter));
        String plain = "CREATE TABLE \"shop\".\"parent\"(\"id\" integer NOT NULL , PRIMARY KEY (\"id\"))";
        assertEquals(plain, KineticaDDLGenerator.createTableWithoutForeignKeys(plain));
    }

    private static Column column(String typeName, int precision, int scale) {
        Column column = new Column();
        column.setName("c");
        column.setTypeName(typeName);
        column.setPrecision(precision);
        column.setColumnDisplaySize(precision);
        column.setScale(scale);
        return column;
    }
}
