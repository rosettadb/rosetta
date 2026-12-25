package com.adaptivescale;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import queryhelper.pojo.GenericResponse;
import queryhelper.pojo.QueryRequest;
import queryhelper.service.AIService;


public class AIServiceTest {

    @Test
    void testIsSelectStatementGoodCase() {
        String goodQuery = "SELECT * FROM table_name;";
        assertTrue(AIService.isSelectStatement(goodQuery));
    }

    @Test
    void testIsSelectStatementBadCase() {
        String badQuery = "UPDATE table_name SET column_name = value WHERE condition;";
        assertFalse(AIService.isSelectStatement(badQuery));
    }

    @Test
    void testSelectFollowedByAnotherStatementIsNotASelect() {
        assertFalse(AIService.isSelectStatement("SELECT 1; DROP TABLE table_name;"));
    }

    @Test
    void testNonSelectIsReturnedAndNotExecuted() {
        String query = "DELETE FROM table_name";
        QueryRequest request = new QueryRequest();
        request.setQuery("remove everything");

        // No connection is given: executing the statement would fail, returning it must not.
        GenericResponse response = AIService.runGeneratedQuery(query, request, null, 10, null, null);

        assertTrue(response.getMessage().contains(query));
        assertNull(response.getData());
    }

}
