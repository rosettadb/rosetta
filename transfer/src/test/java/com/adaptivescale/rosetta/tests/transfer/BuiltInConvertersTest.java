package com.adaptivescale.rosetta.tests.transfer;

import com.adaptivescale.rosetta.transfer.converter.ColumnConverter;
import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.ConverterRegistry;
import com.adaptivescale.rosetta.transfer.converters.MySqlBitToPostgresBitConverter;
import com.adaptivescale.rosetta.transfer.converters.MySqlYearConverter;
import com.adaptivescale.rosetta.transfer.converters.PostgresInetToMySqlUnsignedIntConverter;
import com.adaptivescale.rosetta.transfer.converters.PostgresMoneyConverter;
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
    void ipv4HostAddressBecomesTheNumberMySqlUses() throws SQLException {
        assertEquals(3232235786L, PostgresInetToMySqlUnsignedIntConverter.toNumber("192.168.1.10"));
        assertEquals(3232235786L, PostgresInetToMySqlUnsignedIntConverter.toNumber("192.168.1.10/32"));
        assertEquals(4294967295L, PostgresInetToMySqlUnsignedIntConverter.toNumber("255.255.255.255"));
        assertEquals(0L, PostgresInetToMySqlUnsignedIntConverter.toNumber("0.0.0.0"));
    }

    @Test
    void addressesThatDoNotFitAreRejected() {
        assertThrows(SQLException.class, () -> PostgresInetToMySqlUnsignedIntConverter.toNumber("192.168.1.0/24"));
        assertThrows(SQLException.class, () -> PostgresInetToMySqlUnsignedIntConverter.toNumber("::1"));
        assertThrows(SQLException.class, () -> PostgresInetToMySqlUnsignedIntConverter.toNumber("300.1.1.1"));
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
    void builtInConvertersAreFoundAndChosenForTheirColumns() {
        ConverterRegistry registry = ConverterRegistry.load();
        ColumnInfo money = new ColumnInfo("postgres", "price", "money", Types.DOUBLE, 0, 0);
        ColumnInfo inet = new ColumnInfo("postgres", "ip", "inet", Types.OTHER, 0, 0);
        ColumnInfo mysqlFloat = new ColumnInfo("mysql", "price", "FLOAT", Types.REAL, 0, 0);
        ColumnInfo mysqlUnsignedInt = new ColumnInfo("mysql", "ip", "INT UNSIGNED", Types.INTEGER, 0, 0);
        ColumnInfo mysqlText = new ColumnInfo("mysql", "ip", "TEXT", Types.LONGVARCHAR, 0, 0);

        assertInstanceOf(PostgresMoneyConverter.class, registry.resolve(money, mysqlFloat).getReader());

        ColumnConverter inetPair = registry.resolve(inet, mysqlUnsignedInt);
        assertInstanceOf(PostgresInetToMySqlUnsignedIntConverter.class, inetPair.getReader());
        assertSame(inetPair.getReader(), inetPair.getWriter());

        assertSame(registry.getDefaultConverter(), registry.resolve(inet, mysqlText).getReader());

        ColumnInfo mysqlYear = new ColumnInfo("mysql", "y", "YEAR", Types.DATE, 0, 0);
        ColumnInfo mysqlBit = new ColumnInfo("mysql", "flag", "BIT", Types.BIT, 1, 0);
        ColumnInfo postgresInteger = new ColumnInfo("postgres", "y", "int4", Types.INTEGER, 10, 0);
        ColumnInfo postgresBit = new ColumnInfo("postgres", "flag", "bit", Types.BIT, 1, 0);
        assertInstanceOf(MySqlYearConverter.class, registry.resolve(mysqlYear, postgresInteger).getReader());
        assertInstanceOf(MySqlBitToPostgresBitConverter.class, registry.resolve(mysqlBit, postgresBit).getWriter());
    }
}
