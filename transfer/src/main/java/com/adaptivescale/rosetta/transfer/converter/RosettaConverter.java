package com.adaptivescale.rosetta.transfer.converter;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares which columns a {@link ValueConverter} applies to. Anything left out means "any".
 *
 * <ul>
 *   <li>Database names are the dbType values of the connection config ("postgres", "mysql", ...).</li>
 *   <li>Type names are written as the database reports them ("money", "INT UNSIGNED", ...);
 *       upper and lower case do not matter.</li>
 *   <li>A type can only be named together with its database.</li>
 * </ul>
 *
 * <p>For each column the most specific matching converter is used: an exact pair first, then a
 * source type, then a target type, then a whole database, and the default when nothing matches.
 */
@Target({ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
public @interface RosettaConverter {

    String sourceDb() default "";

    String[] sourceTypes() default {};

    String targetDb() default "";

    String[] targetTypes() default {};
}
