package com.adaptivescale.rosetta.common;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Driver;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The JDBC drivers found in a drivers folder.
 *
 * Each driver is loaded as its own group, separate from the other drivers, so two drivers that
 * bring different versions of the same library cannot get in each other's way. A group is
 *
 *   - one jar placed directly in the folder, or
 *   - one subfolder with the driver jar and the jars it depends on.
 *
 * Nothing here knows any driver by name. A driver is found through the standard JDBC marker
 * inside its jar (META-INF/services/java.sql.Driver) and chosen by asking it whether it accepts
 * the connection URL, which is how java.sql.DriverManager works as well.
 *
 * The folder is set once by the application (the CLI does it at start). When no folder is set,
 * nothing changes: drivers are taken from the application classpath through DriverManager.
 */
public final class DriverFolder {

    private static final Logger log = LoggerFactory.getLogger(DriverFolder.class);
    private static final String JAR = ".jar";
    // Guards the provider iteration against a driver jar whose marker file can never be read.
    private static final int MAX_BROKEN_PROVIDERS = 50;

    private static volatile DriverFolder current;

    private final Path folder;
    private final ClassLoader parent;
    private List<Group> groups;
    private ActiveDrivers activeDrivers;

    private DriverFolder(Path folder, ClassLoader parent) {
        this.folder = folder;
        this.parent = parent;
    }

    /** Makes the given folder the place JDBC drivers are loaded from. */
    public static void use(Path folder) {
        current = new DriverFolder(folder, DriverFolder.class.getClassLoader());
    }

    /** Same as {@link #use(Path)}, with the class loader the driver groups are children of. */
    public static void use(Path folder, ClassLoader parent) {
        current = new DriverFolder(folder, parent);
    }

    /** Stops using a drivers folder; drivers come from the application classpath again. */
    public static void reset() {
        current = null;
    }

    /** The folder in use, or null when none was set. */
    public static DriverFolder current() {
        return current;
    }

    public Path getFolder() {
        return folder;
    }

    /**
     * Finds the driver in the folder that accepts the URL.
     * When several drivers accept it, the newest one by name is used.
     *
     * @return the driver, or null when no driver in the folder accepts the URL
     */
    public synchronized Driver findDriver(String url) {
        return findDriver(url, null);
    }

    /**
     * Finds the driver in the folder that accepts the URL.
     *
     * Several drivers may accept one URL: two versions of the same driver kept side by side
     * (DuckDB 1.x next to DuckDB 2.x). {@code preferred} picks among them: it is the name, or
     * a part of the name, of the driver's jar file or subfolder. Without it the newest one by
     * name is used ("duckdb_jdbc-2.0.1.0.jar" before "duckdb_jdbc-1.5.6.0.jar").
     *
     * @param preferred the driver the connection asks for; null or blank for none
     * @return the driver, or null when no driver in the folder accepts the URL
     * @throws IllegalArgumentException when drivers accept the URL but none has the preferred name
     */
    public synchronized Driver findDriver(String url, String preferred) {
        List<Group> acceptingGroups = new ArrayList<>();
        List<Driver> acceptingDrivers = new ArrayList<>();
        for (Group group : groups()) {
            Driver match = group.driverFor(url);
            if (match != null) {
                acceptingGroups.add(group);
                acceptingDrivers.add(match);
            }
        }
        if (acceptingGroups.isEmpty()) {
            return null;
        }

        boolean named = preferred != null && !preferred.isBlank();
        String wanted = named ? preferred.trim().toLowerCase(Locale.ROOT) : null;
        int chosen = -1;
        for (int index = 0; index < acceptingGroups.size(); index++) {
            String name = acceptingGroups.get(index).name;
            if (named && !name.toLowerCase(Locale.ROOT).contains(wanted)) {
                continue;
            }
            if (chosen < 0 || compareNames(name, acceptingGroups.get(chosen).name) > 0) {
                chosen = index;
            }
        }
        List<String> names = acceptingGroups.stream().map(group -> group.name).collect(Collectors.toList());
        if (chosen < 0) {
            throw new IllegalArgumentException(String.format("No JDBC driver named '%s' accepts this connection URL."
                    + " Drivers in %s that accept it: %s.", preferred.trim(), folder, String.join(", ", names)));
        }

        Group chosenGroup = acceptingGroups.get(chosen);
        if (acceptingGroups.size() > 1) {
            log.debug("Several drivers in {} accept this connection URL: {}. Using '{}'{}.",
                    folder, String.join(", ", names), chosenGroup.name,
                    named ? " (the connection asks for '" + preferred.trim() + "')"
                            : ", the newest by name; set 'driver' on the connection to use another");
        }
        activate(chosenGroup);
        log.debug("Using JDBC driver {} from '{}'", acceptingDrivers.get(chosen).getClass().getName(), chosenGroup.name);
        return acceptingDrivers.get(chosen);
    }

    /**
     * Compares two driver names the way versions are read: runs of digits as numbers, the
     * rest as text without regard to case. "driver-10.jar" comes after "driver-9.jar".
     */
    static int compareNames(String first, String second) {
        int i = 0;
        int j = 0;
        while (i < first.length() && j < second.length()) {
            char a = first.charAt(i);
            char b = second.charAt(j);
            if (Character.isDigit(a) && Character.isDigit(b)) {
                int endA = i;
                while (endA < first.length() && Character.isDigit(first.charAt(endA))) {
                    endA++;
                }
                int endB = j;
                while (endB < second.length() && Character.isDigit(second.charAt(endB))) {
                    endB++;
                }
                java.math.BigInteger numberA = new java.math.BigInteger(first.substring(i, endA));
                java.math.BigInteger numberB = new java.math.BigInteger(second.substring(j, endB));
                int byNumber = numberA.compareTo(numberB);
                if (byNumber != 0) {
                    return byNumber;
                }
                i = endA;
                j = endB;
            } else {
                int byLetter = Character.compare(Character.toLowerCase(a), Character.toLowerCase(b));
                if (byLetter != 0) {
                    return byLetter;
                }
                i++;
                j++;
            }
        }
        return Integer.compare(first.length() - i, second.length() - j);
    }

    /**
     * The class loaders of all driver groups, for code that looks for its own extensions
     * (for example value converters) next to the drivers.
     */
    public synchronized List<ClassLoader> classLoaders() {
        List<ClassLoader> loaders = new ArrayList<>();
        for (Group group : groups()) {
            loaders.add(group.loader());
        }
        return loaders;
    }

    /** The jar files of all driver groups. */
    public synchronized List<URL> jarUrls() {
        List<URL> urls = new ArrayList<>();
        for (Group group : groups()) {
            urls.addAll(group.urls());
        }
        return urls;
    }

    /** The names of the groups found in the folder (jar file names and subfolder names). */
    public synchronized List<String> groupNames() {
        return groups().stream().map(group -> group.name).collect(Collectors.toList());
    }

    private List<Group> groups() {
        if (groups == null) {
            groups = scan();
        }
        return groups;
    }

    private List<Group> scan() {
        List<Group> found = new ArrayList<>();
        if (!Files.isDirectory(folder)) {
            return found;
        }
        List<Path> entries;
        try (Stream<Path> children = Files.list(folder)) {
            entries = children.sorted().collect(Collectors.toList());
        } catch (IOException e) {
            log.warn("Can not read the drivers folder {}: {}", folder, e.getMessage());
            return found;
        }
        for (Path entry : entries) {
            String name = entry.getFileName().toString();
            if (name.startsWith(".")) {
                continue;
            }
            if (Files.isDirectory(entry)) {
                List<Path> jars = jarsBelow(entry);
                if (!jars.isEmpty()) {
                    found.add(new Group(name, jars));
                }
            } else if (isJar(entry)) {
                found.add(new Group(name, Collections.singletonList(entry)));
            }
        }
        return found;
    }

    private static List<Path> jarsBelow(Path directory) {
        try (Stream<Path> files = Files.walk(directory)) {
            return files.filter(Files::isRegularFile).filter(DriverFolder::isJar).sorted().collect(Collectors.toList());
        } catch (IOException e) {
            log.warn("Can not read the driver folder {}: {}", directory, e.getMessage());
            return Collections.emptyList();
        }
    }

    private static boolean isJar(Path path) {
        return path.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(JAR);
    }

    /**
     * Some libraries look classes and files up through the thread's class loader. Point it at
     * the drivers that are in use, so those lookups find what they found when every driver jar
     * was on the application classpath.
     */
    private void activate(Group group) {
        Thread thread = Thread.currentThread();
        if (activeDrivers == null) {
            ClassLoader threadLoader = thread.getContextClassLoader();
            activeDrivers = new ActiveDrivers(threadLoader != null ? threadLoader : parent);
        }
        activeDrivers.add(group.loader());
        if (thread.getContextClassLoader() != activeDrivers) {
            thread.setContextClassLoader(activeDrivers);
        }
    }

    private final class Group {
        private final String name;
        private final List<Path> jars;
        private URLClassLoader loader;
        private List<Driver> drivers;

        private Group(String name, List<Path> jars) {
            this.name = name;
            this.jars = jars;
        }

        private List<URL> urls() {
            List<URL> urls = new ArrayList<>();
            for (Path jar : jars) {
                try {
                    urls.add(jar.toUri().toURL());
                } catch (MalformedURLException e) {
                    log.warn("Skipping driver file {}: {}", jar, e.getMessage());
                }
            }
            return urls;
        }

        private URLClassLoader loader() {
            if (loader == null) {
                loader = new URLClassLoader("rosetta-driver:" + name, urls().toArray(new URL[0]), parent);
            }
            return loader;
        }

        private Driver driverFor(String url) {
            for (Driver driver : drivers()) {
                try {
                    if (driver.acceptsURL(url)) {
                        return driver;
                    }
                } catch (Exception | LinkageError e) {
                    log.debug("Driver {} in '{}' could not check the URL: {}", driver.getClass().getName(), name, e.toString());
                }
            }
            return null;
        }

        private List<Driver> drivers() {
            if (drivers != null) {
                return drivers;
            }
            drivers = new ArrayList<>();
            URLClassLoader groupLoader = loader();
            Thread thread = Thread.currentThread();
            ClassLoader previous = thread.getContextClassLoader();
            thread.setContextClassLoader(groupLoader);
            try {
                Iterator<Driver> providers = ServiceLoader.load(Driver.class, groupLoader).iterator();
                int broken = 0;
                while (broken < MAX_BROKEN_PROVIDERS) {
                    try {
                        if (!providers.hasNext()) {
                            break;
                        }
                        Driver driver = providers.next();
                        // Drivers that live on the application classpath are not part of this group.
                        if (driver.getClass().getClassLoader() == groupLoader) {
                            drivers.add(driver);
                        }
                    } catch (ServiceConfigurationError | LinkageError e) {
                        broken++;
                        log.debug("A driver in '{}' could not be loaded: {}", name, e.toString());
                    }
                }
            } finally {
                thread.setContextClassLoader(previous);
            }
            return drivers;
        }
    }

    /**
     * Class loader for the thread: the application first, then the drivers that are in use.
     */
    private static final class ActiveDrivers extends ClassLoader {
        private final List<URLClassLoader> active = new CopyOnWriteArrayList<>();

        private ActiveDrivers(ClassLoader parent) {
            super("rosetta-active-drivers", parent);
        }

        private void add(URLClassLoader loader) {
            if (!active.contains(loader)) {
                active.add(loader);
            }
        }

        @Override
        protected Class<?> findClass(String name) throws ClassNotFoundException {
            for (URLClassLoader loader : active) {
                try {
                    return loader.loadClass(name);
                } catch (ClassNotFoundException ignored) {
                    // try the next driver in use
                }
            }
            throw new ClassNotFoundException(name);
        }

        @Override
        protected URL findResource(String name) {
            for (URLClassLoader loader : active) {
                URL url = loader.findResource(name);
                if (url != null) {
                    return url;
                }
            }
            return null;
        }

        @Override
        protected Enumeration<URL> findResources(String name) throws IOException {
            List<URL> urls = new ArrayList<>();
            for (URLClassLoader loader : active) {
                urls.addAll(Collections.list(loader.findResources(name)));
            }
            return Collections.enumeration(urls);
        }
    }
}
