package com.adaptivescale.rosetta.cli.services;

import com.adaptivescale.rosetta.common.DriverFolder;
import com.adaptivescale.rosetta.common.TranslationMatrix;
import com.adaptivescale.rosetta.common.annotations.RosettaModule;
import com.adaptivescale.rosetta.common.helpers.ModuleLoader;
import com.adaptivescale.rosetta.common.models.DriverInfo;
import com.adaptivescale.rosetta.common.types.RosettaModuleTypes;
import com.adaptivescale.rosetta.ddl.DDLFactory;
import com.adaptivescale.rosetta.transfer.dialect.TransferDialects;
import com.adataptivescale.rosetta.source.core.extractors.column.ColumnsExtractor;
import com.adataptivescale.rosetta.source.core.extractors.table.DefaultTablesExtractor;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * What this build of Rosetta can do, as data ('rosetta capabilities'): its version, commands
 * and options that were added over time, and per database what is there for it.
 *
 * Everything is read from what the build really contains (the registered modules, the
 * translation matrix, the driver list), so the answer cannot drift from the code. The one
 * list kept by hand is which transfer pairs were run against real databases
 * (transfer_verified.yaml).
 *
 * The shape is a contract for programs that read it. Fields are only ever added; when one has
 * to change meaning or go away, {@link #SCHEMA_VERSION} is raised.
 */
public class CapabilitiesService {

    public static final int SCHEMA_VERSION = 1;

    private static final String VERIFIED_PAIRS_RESOURCE = "/transfer_verified.yaml";
    /** DuckLake has no module of its own kind: its generator is picked by name in SourceGeneratorFactory. */
    private static final String DUCKLAKE = "ducklake";

    private CapabilitiesService() {
    }

    /**
     * @param version  the version of this build
     * @param commands the names of the commands of the CLI
     * @param drivers  the driver list (drivers.yaml)
     */
    public static Map<String, Object> describe(String version, Collection<String> commands, List<DriverInfo> drivers) {
        Set<String> tableExtractors = modulesOf(DefaultTablesExtractor.class.getPackageName(), RosettaModuleTypes.TABLE_EXTRACTOR);
        Set<String> columnExtractors = modulesOf(ColumnsExtractor.class.getPackageName(), RosettaModuleTypes.COLUMN_EXTRACTOR);
        Set<String> ddlGenerators = modulesOf(DDLFactory.class.getPackageName(), RosettaModuleTypes.DDL_GENERATOR);
        Set<String> ddlExecutors = modulesOf(DDLFactory.class.getPackageName(), RosettaModuleTypes.DDL_EXECUTOR);
        Set<String> changeComparators = modulesOf(DDLFactory.class.getPackageName(), RosettaModuleTypes.CHANGE_COMPARATOR);
        Set<String> transferDialects = modulesOf(TransferDialects.class.getPackageName(), RosettaModuleTypes.TRANSFER_DIALECT);
        Map<String, List<String>> translations = TranslationMatrix.getInstance().findTranslationPairs();

        // 'apply' needs all three for a database.
        Set<String> applyTargets = new TreeSet<>(ddlGenerators);
        applyTargets.retainAll(ddlExecutors);
        applyTargets.retainAll(changeComparators);

        Set<String> databaseTypes = new TreeSet<>();
        databaseTypes.addAll(tableExtractors);
        databaseTypes.addAll(columnExtractors);
        databaseTypes.addAll(ddlGenerators);
        databaseTypes.addAll(ddlExecutors);
        databaseTypes.addAll(transferDialects);
        databaseTypes.add(DUCKLAKE);
        translations.forEach((source, targets) -> {
            databaseTypes.add(source);
            databaseTypes.addAll(targets);
        });
        drivers.stream().map(DriverInfo::getDbType).filter(type -> type != null && !type.isBlank())
                .forEach(databaseTypes::add);

        Map<String, Object> databases = new LinkedHashMap<>();
        for (String type : databaseTypes) {
            Map<String, Object> database = new LinkedHashMap<>();
            // Every database can be extracted through plain JDBC; some have extractors of their own.
            boolean ownExtractor = tableExtractors.contains(type) || columnExtractors.contains(type) || DUCKLAKE.equals(type);
            database.put("extract", ownExtractor ? "dedicated" : "generic");
            database.put("apply", applyTargets.contains(type));
            database.put("translatesTo", translations.getOrDefault(type, Collections.emptyList()).stream()
                    .filter(target -> !target.equals(type)).collect(Collectors.toList()));
            database.put("transferDialect", transferDialects.contains(type) ? "dedicated" : "default");
            database.put("drivers", drivers.stream().filter(driver -> type.equals(driver.getDbType()))
                    .map(CapabilitiesService::describeDriver).collect(Collectors.toList()));
            databases.put(type, database);
        }

        Set<String> verified = verifiedPairs();
        List<Map<String, Object>> pairs = new ArrayList<>();
        for (String source : databaseTypes) {
            for (String target : applyTargets) {
                // The same kind of database on both sides needs no translation.
                boolean translates = source.equals(target)
                        || translations.getOrDefault(source, Collections.emptyList()).contains(target);
                if (!translates) {
                    continue;
                }
                Map<String, Object> pair = new LinkedHashMap<>();
                pair.put("source", source);
                pair.put("target", target);
                pair.put("verified", verified.contains(pairKey(source, target)));
                pairs.add(pair);
            }
        }

        Map<String, Object> features = new LinkedHashMap<>();
        // Options that came after the first releases; a reader checks them before using one.
        features.put("transfer", commands.contains("transfer"));
        features.put("transferProgressJson", true);
        features.put("applySafeMode", true);
        features.put("applyDryRun", true);
        features.put("connectionDriver", true);
        features.put("connectionTables", true);

        Map<String, Object> transfer = new LinkedHashMap<>();
        // A pair is listed when extract (with -t), apply and transfer all have what they need for it:
        // the source's types can be translated into the target's, and the target's tables can be created.
        transfer.put("pairs", pairs);

        Map<String, Object> capabilities = new LinkedHashMap<>();
        capabilities.put("schemaVersion", SCHEMA_VERSION);
        capabilities.put("version", version);
        capabilities.put("commands", new TreeSet<>(commands));
        capabilities.put("features", features);
        capabilities.put("databases", databases);
        capabilities.put("transfer", transfer);
        capabilities.put("driversFolder", describeDriversFolder());
        return capabilities;
    }

    private static Map<String, Object> describeDriver(DriverInfo driver) {
        Map<String, Object> described = new LinkedHashMap<>();
        described.put("name", driver.getName());
        described.put("file", fileNameOf(driver.getLink()));
        described.put("bundled", driver.isBundled());
        return described;
    }

    /** The drivers folder in use and the drivers that are in it right now. */
    private static Map<String, Object> describeDriversFolder() {
        Map<String, Object> described = new LinkedHashMap<>();
        DriverFolder folder = DriverFolder.current();
        described.put("path", folder == null ? null : folder.getFolder().toAbsolutePath().toString());
        described.put("installed", folder == null ? Collections.emptyList() : folder.groupNames());
        return described;
    }

    /** The file a driver link downloads, without ".zip": the name the driver has in the drivers folder. */
    static String fileNameOf(String link) {
        if (link == null) {
            return null;
        }
        String name = link.substring(link.lastIndexOf('/') + 1);
        return name.toLowerCase(Locale.ROOT).endsWith(".zip") ? name.substring(0, name.length() - ".zip".length()) : name;
    }

    private static Set<String> modulesOf(String packageName, RosettaModuleTypes type) {
        return ModuleLoader.loadModuleByAnnotationType(packageName, type).stream()
                .map(module -> module.getAnnotation(RosettaModule.class).name())
                .collect(Collectors.toCollection(TreeSet::new));
    }

    private static Set<String> verifiedPairs() {
        try (InputStream resource = CapabilitiesService.class.getResourceAsStream(VERIFIED_PAIRS_RESOURCE)) {
            if (resource == null) {
                return Collections.emptySet();
            }
            List<String> lines = new ObjectMapper(new YAMLFactory()).readValue(resource, new TypeReference<List<String>>() {
            });
            Set<String> pairs = new TreeSet<>();
            for (String line : lines) {
                String[] sides = line.split("->");
                if (sides.length != 2) {
                    throw new IllegalStateException("transfer_verified.yaml: '" + line + "' is not written as \"source -> target\".");
                }
                pairs.add(pairKey(sides[0].trim(), sides[1].trim()));
            }
            return pairs;
        } catch (IOException e) {
            throw new IllegalStateException("transfer_verified.yaml could not be read.", e);
        }
    }

    private static String pairKey(String source, String target) {
        return source + " -> " + target;
    }
}
