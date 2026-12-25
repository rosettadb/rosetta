package com.adaptivescale.rosetta.tests.transfer;

import com.adaptivescale.rosetta.transfer.converter.ColumnConverter;
import com.adaptivescale.rosetta.transfer.converter.ColumnInfo;
import com.adaptivescale.rosetta.transfer.converter.ConverterRegistry;
import com.adaptivescale.rosetta.transfer.converter.DefaultValueConverter;
import com.adaptivescale.rosetta.transfer.converter.RosettaConverter;
import external.converters.ExternalUpperCaseConverter;
import org.junit.jupiter.api.Test;

import java.sql.Types;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

// The tests live outside com.adaptivescale.rosetta.transfer on purpose: that package is searched
// for real converters, and the sample converters below must not be picked up as such.
class ConverterRegistryTest {

    private static final ColumnInfo PG_MONEY = new ColumnInfo("postgres", "amount", "money", Types.DOUBLE, 0, 0);
    private static final ColumnInfo PG_TEXT = new ColumnInfo("postgres", "note", "text", Types.VARCHAR, 0, 0);
    private static final ColumnInfo MYSQL_DOUBLE = new ColumnInfo("mysql", "amount", "DOUBLE", Types.DOUBLE, 0, 0);
    private static final ColumnInfo MYSQL_TEXT = new ColumnInfo("mysql", "note", "TEXT", Types.LONGVARCHAR, 0, 0);
    private static final ColumnInfo ORACLE_NUMBER = new ColumnInfo("oracle", "amount", "NUMBER", Types.NUMERIC, 0, 0);

    @RosettaConverter(sourceDb = "postgres", sourceTypes = "money", targetDb = "mysql", targetTypes = "double")
    static class ExactPair extends DefaultValueConverter {
    }

    @RosettaConverter(sourceDb = "postgres", sourceTypes = "money")
    static class SourceType extends DefaultValueConverter {
    }

    @RosettaConverter(targetDb = "mysql", targetTypes = "double")
    static class TargetType extends DefaultValueConverter {
    }

    @RosettaConverter(sourceDb = "postgres")
    static class SourceDatabase extends DefaultValueConverter {
    }

    @RosettaConverter(targetDb = "mysql")
    static class TargetDatabase extends DefaultValueConverter {
    }

    @RosettaConverter(sourceDb = "postgres", sourceTypes = "money")
    static class SecondSourceType extends DefaultValueConverter {
    }

    @RosettaConverter(sourceTypes = "money")
    static class TypeWithoutDatabase extends DefaultValueConverter {
    }

    @RosettaConverter
    static class NothingDeclared extends DefaultValueConverter {
    }

    static class NotAnnotated extends DefaultValueConverter {
    }

    @Test
    void defaultIsUsedWhenNothingIsRegistered() {
        ConverterRegistry registry = new ConverterRegistry(List.of());

        ColumnConverter resolved = registry.resolve(PG_MONEY, MYSQL_DOUBLE);

        assertSame(registry.getDefaultConverter(), resolved.getReader());
        assertSame(registry.getDefaultConverter(), resolved.getWriter());
    }

    @Test
    void exactPairWinsOverEverythingElseOnBothSides() {
        ExactPair exactPair = new ExactPair();
        ConverterRegistry registry = new ConverterRegistry(List.of(
                new SourceDatabase(), new TargetDatabase(), new SourceType(), new TargetType(), exactPair));

        ColumnConverter resolved = registry.resolve(PG_MONEY, MYSQL_DOUBLE);

        assertSame(exactPair, resolved.getReader());
        assertSame(exactPair, resolved.getWriter());
    }

    @Test
    void sourceTypeReadsAndTargetTypeWritesWhenThereIsNoExactPair() {
        SourceType sourceType = new SourceType();
        TargetType targetType = new TargetType();
        ConverterRegistry registry = new ConverterRegistry(List.of(
                new SourceDatabase(), new TargetDatabase(), sourceType, targetType));

        ColumnConverter resolved = registry.resolve(PG_MONEY, MYSQL_DOUBLE);

        assertSame(sourceType, resolved.getReader());
        assertSame(targetType, resolved.getWriter());
    }

    @Test
    void sourceTypeAloneHandlesBothSides() {
        SourceType sourceType = new SourceType();
        ConverterRegistry registry = new ConverterRegistry(List.of(sourceType));

        ColumnConverter resolved = registry.resolve(PG_MONEY, ORACLE_NUMBER);

        assertSame(sourceType, resolved.getReader());
        assertSame(sourceType, resolved.getWriter());
    }

    @Test
    void databaseLevelIsUsedWhenNoTypeMatches() {
        SourceDatabase sourceDatabase = new SourceDatabase();
        TargetDatabase targetDatabase = new TargetDatabase();
        ConverterRegistry registry = new ConverterRegistry(List.of(
                sourceDatabase, targetDatabase, new SourceType(), new TargetType()));

        ColumnConverter resolved = registry.resolve(PG_TEXT, MYSQL_TEXT);

        assertSame(sourceDatabase, resolved.getReader());
        assertSame(targetDatabase, resolved.getWriter());
    }

    @Test
    void otherDatabasesAreNotAffected() {
        ConverterRegistry registry = new ConverterRegistry(List.of(new SourceType(), new TargetDatabase()));

        ColumnConverter resolved = registry.resolve(MYSQL_DOUBLE, ORACLE_NUMBER);

        assertSame(registry.getDefaultConverter(), resolved.getReader());
        assertSame(registry.getDefaultConverter(), resolved.getWriter());
    }

    @Test
    void typeAndDatabaseNamesIgnoreCase() {
        TargetType targetType = new TargetType();
        ConverterRegistry registry = new ConverterRegistry(List.of(targetType));
        ColumnInfo upperCaseTarget = new ColumnInfo("MySQL", "amount", "Double", Types.DOUBLE, 0, 0);

        assertSame(targetType, registry.resolve(PG_MONEY, upperCaseTarget).getWriter());
    }

    @Test
    void twoConvertersForTheSameColumnsAreRejected() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> new ConverterRegistry(List.of(new SourceType(), new SecondSourceType())));

        assertTrue(error.getMessage().contains("same columns"), error.getMessage());
    }

    @Test
    void typeWithoutDatabaseIsRejected() {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> new ConverterRegistry(List.of(new TypeWithoutDatabase())));

        assertTrue(error.getMessage().contains("together with its database"), error.getMessage());
    }

    @Test
    void converterThatDeclaresNothingIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new ConverterRegistry(List.of(new NothingDeclared())));
    }

    @Test
    void converterWithoutAnnotationIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> new ConverterRegistry(List.of(new NotAnnotated())));
    }

    @Test
    void convertersInAnExtraPackageAreFound() {
        ConverterRegistry registry = ConverterRegistry.load(List.of("external.converters"));
        ColumnInfo externalColumn = new ColumnInfo("externaldb", "name", "LABEL", Types.VARCHAR, 0, 0);

        assertInstanceOf(ExternalUpperCaseConverter.class, registry.resolve(externalColumn, MYSQL_TEXT).getReader());
    }

    @Test
    void extraPackagesAreOnlySearchedWhenAsked() {
        ConverterRegistry registry = ConverterRegistry.load(List.of());
        ColumnInfo externalColumn = new ColumnInfo("externaldb", "name", "LABEL", Types.VARCHAR, 0, 0);

        assertSame(registry.getDefaultConverter(), registry.resolve(externalColumn, MYSQL_TEXT).getReader());
    }
}
