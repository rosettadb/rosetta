package com.adaptivescale.rosetta.transfer.converter;

import com.adaptivescale.rosetta.common.DriverFolder;
import org.reflections.Reflections;
import org.reflections.util.ConfigurationBuilder;

import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Knows every {@link ValueConverter} and picks the ones to use for a column.
 *
 * <p>Lookup works on what the live databases report (database, column type) and nothing else.
 * For the reader the most specific match on the source side wins, for the writer the most
 * specific match on the target side. When nothing matches, the default converter is used.
 */
public class ConverterRegistry {

    /** Comma separated list of extra packages to search for converters, for example from a jar in the drivers folder. */
    public static final String EXTRA_PACKAGES_ENV = "ROSETTA_CONVERTER_PACKAGES";

    private static final String BUILT_IN_PACKAGE = "com.adaptivescale.rosetta.transfer";
    private static final String ANY = "*";

    private final ValueConverter defaultConverter = new DefaultValueConverter();
    private final Map<String, ValueConverter> convertersByKey = new HashMap<>();

    public ConverterRegistry(Collection<? extends ValueConverter> converters) {
        converters.forEach(this::register);
    }

    /** Built-in converters plus the packages named in {@value #EXTRA_PACKAGES_ENV}. */
    public static ConverterRegistry load() {
        String extraPackages = System.getenv(EXTRA_PACKAGES_ENV);
        if (extraPackages == null || extraPackages.isBlank()) {
            return load(Collections.emptyList());
        }
        return load(Arrays.asList(extraPackages.split(",")));
    }

    /** Built-in converters plus the given packages. */
    public static ConverterRegistry load(Collection<String> extraPackages) {
        Set<String> packages = new TreeSet<>();
        packages.add(BUILT_IN_PACKAGE);
        extraPackages.stream().map(String::trim).filter(name -> !name.isEmpty()).forEach(packages::add);

        List<ValueConverter> converters = new ArrayList<>();
        for (String packageName : packages) {
            // Sorted by class name so that problems are reported the same way on every run.
            Set<Class<?>> annotated = scanner(packageName).getTypesAnnotatedWith(RosettaConverter.class, true);
            annotated.stream()
                    .sorted((left, right) -> left.getName().compareTo(right.getName()))
                    .forEach(type -> converters.add(instantiate(type)));
        }
        return new ConverterRegistry(converters);
    }

    /**
     * The built-in package is searched on the application classpath. Extra packages are searched
     * in the drivers folder as well, where a jar with converters sits next to the drivers
     * (on its own, or inside the subfolder of the driver whose classes it needs).
     */
    private static Reflections scanner(String packageName) {
        DriverFolder driverFolder = DriverFolder.current();
        if (BUILT_IN_PACKAGE.equals(packageName) || driverFolder == null) {
            return new Reflections(packageName);
        }
        List<ClassLoader> loaders = new ArrayList<>();
        loaders.add(ConverterRegistry.class.getClassLoader());
        loaders.addAll(driverFolder.classLoaders());
        ClassLoader[] all = loaders.toArray(new ClassLoader[0]);
        return new Reflections(new ConfigurationBuilder().forPackage(packageName, all).addClassLoaders(all));
    }

    /** Picks the converters for one source column and its target column. */
    public ColumnConverter resolve(ColumnInfo source, ColumnInfo target) {
        String[] sourceSides = sides(source);
        String[] targetSides = sides(target);

        ValueConverter reader = defaultConverter;
        ValueConverter writer = defaultConverter;
        boolean readerFound = false;
        boolean writerFound = false;

        // Index 0 is the most specific side (database and type), index 2 the least (anything).
        for (int primary = 0; primary < 3; primary++) {
            for (int secondary = 0; secondary < 3; secondary++) {
                if (!readerFound) {
                    ValueConverter candidate = convertersByKey.get(key(sourceSides[primary], targetSides[secondary]));
                    if (candidate != null) {
                        reader = candidate;
                        readerFound = true;
                    }
                }
                if (!writerFound) {
                    ValueConverter candidate = convertersByKey.get(key(sourceSides[secondary], targetSides[primary]));
                    if (candidate != null) {
                        writer = candidate;
                        writerFound = true;
                    }
                }
            }
        }
        return new ColumnConverter(source, target, reader, writer);
    }

    public ValueConverter getDefaultConverter() {
        return defaultConverter;
    }

    private void register(ValueConverter converter) {
        Class<?> type = converter.getClass();
        RosettaConverter declaration = type.getAnnotation(RosettaConverter.class);
        if (declaration == null) {
            throw new IllegalArgumentException("Converter " + type.getName() + " is missing the @RosettaConverter annotation.");
        }

        List<String> sourceSides = declaredSides(type, "source", declaration.sourceDb(), declaration.sourceTypes());
        List<String> targetSides = declaredSides(type, "target", declaration.targetDb(), declaration.targetTypes());
        if (sourceSides.contains(side(ANY, ANY)) && targetSides.contains(side(ANY, ANY))) {
            throw new IllegalArgumentException("Converter " + type.getName()
                    + " does not say which columns it is for. Set at least a source or a target database.");
        }

        for (String sourceSide : sourceSides) {
            for (String targetSide : targetSides) {
                String key = key(sourceSide, targetSide);
                ValueConverter existing = convertersByKey.putIfAbsent(key, converter);
                if (existing != null && existing != converter) {
                    throw new IllegalArgumentException("Two converters are registered for the same columns ("
                            + key + "): " + existing.getClass().getName() + " and " + type.getName());
                }
            }
        }
    }

    private static List<String> declaredSides(Class<?> type, String sideName, String database, String[] types) {
        String normalizedDatabase = normalize(database);
        if (normalizedDatabase.isEmpty()) {
            if (types.length > 0) {
                throw new IllegalArgumentException("Converter " + type.getName() + " names " + sideName
                        + " types without a " + sideName + " database. A type can only be named together with its database.");
            }
            return List.of(side(ANY, ANY));
        }
        if (types.length == 0) {
            return List.of(side(normalizedDatabase, ANY));
        }
        List<String> sides = new ArrayList<>();
        for (String typeName : types) {
            String normalizedType = normalize(typeName);
            if (normalizedType.isEmpty()) {
                throw new IllegalArgumentException("Converter " + type.getName() + " has an empty " + sideName + " type name.");
            }
            sides.add(side(normalizedDatabase, normalizedType));
        }
        return sides;
    }

    private static String[] sides(ColumnInfo column) {
        String database = normalize(column.getDatabase());
        return new String[]{
                side(database, normalize(column.getTypeName())),
                side(database, ANY),
                side(ANY, ANY)
        };
    }

    private static ValueConverter instantiate(Class<?> type) {
        if (!ValueConverter.class.isAssignableFrom(type)) {
            throw new IllegalArgumentException(type.getName() + " is annotated with @RosettaConverter but does not implement ValueConverter.");
        }
        try {
            return (ValueConverter) type.getDeclaredConstructor().newInstance();
        } catch (InstantiationException | IllegalAccessException | InvocationTargetException | NoSuchMethodException e) {
            throw new IllegalArgumentException("Converter " + type.getName() + " needs a public constructor without arguments.", e);
        }
    }

    private static String side(String database, String type) {
        return database + ":" + type;
    }

    private static String key(String sourceSide, String targetSide) {
        return sourceSide + " -> " + targetSide;
    }

    private static String normalize(String value) {
        return value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
    }
}
