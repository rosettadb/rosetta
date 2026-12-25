package com.adaptivescale.rosetta.tests.transfer;

import com.adaptivescale.rosetta.transfer.converter.ColumnConverter;
import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.ConverterRegistry;
import com.adaptivescale.rosetta.transfer.converters.MySqlBitToPostgresBitConverter;
import com.adaptivescale.rosetta.transfer.converters.MySqlYearConverter;
import com.adaptivescale.rosetta.transfer.converters.PostgresBitTargetConverter;
import com.adaptivescale.rosetta.transfer.converters.PostgresBitToMySqlBitConverter;
import com.adaptivescale.rosetta.transfer.converters.PostgresMoneyConverter;
import com.adaptivescale.rosetta.transfer.converters.PostgresUuidToOracleRawConverter;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.SQLException;
import java.sql.Types;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class BuiltInConvertersTest {

    @Test
    void moneyWithDotDecimalsAndCommaThousands() throws SQLException {
        assertEquals(new BigDecimal("1234567.89"), PostgresMoneyConverter.parse("$1,234,567.89"));
        assertEquals(new BigDecimal("12.34"), PostgresMoneyConverter.parse("$12.34"));
        assertEquals(new BigDecimal("0.05"), PostgresMoneyConverter.parse("$.05"));
    }

    @Test
    void moneyWithCommaDecimalsAndDotThousands() throws SQLException {
        assertEquals(new BigDecimal("1234567.89"), PostgresMoneyConverter.parse("1.234.567,89 €"));
        assertEquals(new BigDecimal("12.34"), PostgresMoneyConverter.parse("12,34 €"));
    }

    @Test
    void negativeMoneyInBothNotations() throws SQLException {
        assertEquals(new BigDecimal("-55.10"), PostgresMoneyConverter.parse("-$55.10"));
        assertEquals(new BigDecimal("-55.10"), PostgresMoneyConverter.parse("($55.10)"));
    }

    @Test
    void moneyWithoutDecimals() throws SQLException {
        assertEquals(new BigDecimal("1234"), PostgresMoneyConverter.parse("¥1,234"));
        assertEquals(new BigDecimal("1234567"), PostgresMoneyConverter.parse("1.234.567"));
        assertEquals(new BigDecimal("7"), PostgresMoneyConverter.parse("7"));
    }

    @Test
    void textThatIsNotMoneyIsRejected() {
        assertThrows(SQLException.class, () -> PostgresMoneyConverter.parse("n/a"));
    }

    @Test
    void uuidBecomesItsSixteenBytes() throws SQLException {
        byte[] bytes = PostgresUuidToOracleRawConverter.toBytes("00112233-4455-6677-8899-aabbccddeeff");
        assertEquals(16, bytes.length);
        assertEquals(0x00, bytes[0]);
        assertEquals(0x11, bytes[1]);
        assertEquals((byte) 0xff, bytes[15]);
        assertThrows(SQLException.class, () -> PostgresUuidToOracleRawConverter.toBytes("not-a-uuid"));
    }

    @Test
    void mysqlBitValuesBecomeBitText() throws SQLException {
        assertEquals("1", MySqlBitToPostgresBitConverter.toBits(Boolean.TRUE, 1));
        assertEquals("0", MySqlBitToPostgresBitConverter.toBits(Boolean.FALSE, 1));
        assertEquals("10110001", MySqlBitToPostgresBitConverter.toBits(new byte[]{(byte) 0xB1}, 8));
        assertEquals("00101", MySqlBitToPostgresBitConverter.toBits(new byte[]{0x05}, 5));
        assertEquals("0000000110110001", MySqlBitToPostgresBitConverter.toBits(new byte[]{0x01, (byte) 0xB1}, 16));
    }

    @Test
    void postgresBitTextBecomesTheNumberItSpells() throws SQLException {
        assertEquals(java.math.BigInteger.valueOf(177), PostgresBitToMySqlBitConverter.toNumber("10110001"));
        assertEquals(java.math.BigInteger.ZERO, PostgresBitToMySqlBitConverter.toNumber("00000000"));
        assertEquals(java.math.BigInteger.ONE, PostgresBitToMySqlBitConverter.toNumber("1"));
        assertEquals(new java.math.BigInteger("18446744073709551615"),
                PostgresBitToMySqlBitConverter.toNumber("1".repeat(64)));
        assertThrows(SQLException.class, () -> PostgresBitToMySqlBitConverter.toNumber("true"));
        assertThrows(SQLException.class, () -> PostgresBitToMySqlBitConverter.toNumber(""));
    }

    @Test
    void builtInConvertersAreFoundAndChosenForTheirColumns() {
        ConverterRegistry registry = ConverterRegistry.load();
        ColumnInfo money = new ColumnInfo("postgres", "price", "money", Types.DOUBLE, 0, 0);
        ColumnInfo inet = new ColumnInfo("postgres", "ip", "inet", Types.OTHER, 0, 0);
        ColumnInfo mysqlFloat = new ColumnInfo("mysql", "price", "FLOAT", Types.REAL, 0, 0);
        ColumnInfo mysqlText = new ColumnInfo("mysql", "ip", "VARCHAR", Types.VARCHAR, 43, 0);

        assertInstanceOf(PostgresMoneyConverter.class, registry.resolve(money, mysqlFloat).getReader());

        // A network address goes to a text column and needs no converter of its own.
        assertSame(registry.getDefaultConverter(), registry.resolve(inet, mysqlText).getReader());
        assertSame(registry.getDefaultConverter(), registry.resolve(inet, mysqlText).getWriter());

        ColumnInfo mysqlYear = new ColumnInfo("mysql", "y", "YEAR", Types.DATE, 0, 0);
        ColumnInfo mysqlBit = new ColumnInfo("mysql", "flag", "BIT", Types.BIT, 1, 0);
        ColumnInfo postgresInteger = new ColumnInfo("postgres", "y", "int4", Types.INTEGER, 10, 0);
        ColumnInfo postgresBit = new ColumnInfo("postgres", "flag", "bit", Types.BIT, 1, 0);
        assertInstanceOf(MySqlYearConverter.class, registry.resolve(mysqlYear, postgresInteger).getReader());
        assertInstanceOf(MySqlBitToPostgresBitConverter.class, registry.resolve(mysqlBit, postgresBit).getWriter());
        assertInstanceOf(PostgresBitToMySqlBitConverter.class, registry.resolve(postgresBit, mysqlBit).getWriter());
        // any other source writing into a PostgreSQL bit column
        assertInstanceOf(PostgresBitTargetConverter.class, registry.resolve(postgresBit, postgresBit).getWriter());
    }
}
