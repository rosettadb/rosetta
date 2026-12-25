package com.adaptivescale.rosetta.common.helpers;

import com.adaptivescale.rosetta.common.models.Column;
import com.adaptivescale.rosetta.common.models.ForeignKey;
import com.adaptivescale.rosetta.common.models.Table;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TableOrderTest {

    @Test
    void referencedTablesComeFirst() {
        Table orderLine = table("order_line", "orders", "product");
        Table orders = table("orders", "customer");
        Table customer = table("customer");
        Table product = table("product");

        TableOrder order = TableOrder.of(List.of(orderLine, orders, customer, product));

        assertEquals(List.of("customer", "product", "orders", "order_line"), names(order.getTables()));
        assertTrue(order.getUnordered().isEmpty());
    }

    @Test
    void tablesInACircleComeLastInTheOrderGiven() {
        Table store = table("store", "staff");
        Table staff = table("staff", "store");
        Table city = table("city");

        TableOrder order = TableOrder.of(List.of(store, staff, city));

        assertEquals(List.of("city", "store", "staff"), names(order.getTables()));
        assertEquals(List.of("store", "staff"), names(order.getUnordered()));
    }

    @Test
    void aTableThatReferencesItselfIsOrderedLikeAnyOther() {
        Table node = table("node", "NODE");
        Table leaf = table("leaf", "node");

        TableOrder order = TableOrder.of(List.of(leaf, node));

        assertEquals(List.of("node", "leaf"), names(order.getTables()));
        assertTrue(TableOrder.referencesItself(node));
        assertFalse(TableOrder.referencesItself(leaf));
    }

    @Test
    void aReferenceToATableOutsideTheListIsIgnored() {
        Table orders = table("orders", "customer");

        assertEquals(List.of("orders"), names(TableOrder.of(List.of(orders)).getTables()));
    }

    private static List<String> names(List<Table> tables) {
        return tables.stream().map(Table::getName).collect(Collectors.toList());
    }

    private static Table table(String name, String... parents) {
        Table table = new Table();
        table.setName(name);
        table.setColumns(Arrays.stream(parents).map(parent -> {
            ForeignKey foreignKey = new ForeignKey();
            foreignKey.setPrimaryTableName(parent);
            Column column = new Column();
            column.setName(parent + "_id");
            column.setForeignKeys(List.of(foreignKey));
            return column;
        }).collect(Collectors.toList()));
        return table;
    }
}
