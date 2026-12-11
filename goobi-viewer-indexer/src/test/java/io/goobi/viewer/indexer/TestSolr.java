/**
 * This file is part of the Goobi Solr Indexer - a content indexing tool for the Goobi viewer and OAI-PMH/SRU interfaces.
 *
 * Visit these websites for more information.
 *          - http://www.intranda.com
 *          - http://digiverso.com
 *
 * This program is free software; you can redistribute it and/or modify it under the terms of the GNU General Public License as published by the Free
 * Software Foundation; either version 2 of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE. See the GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License along with this program. If not, see <http://www.gnu.org/licenses/>.
 */
package io.goobi.viewer.indexer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Set;
import java.util.regex.Matcher;

/**
 * Provides the URL of the Solr core the tests write to.
 *
 * <p>The core is a throwaway sidecar container (service {@code test-solr} in {@code compose.yml}); Surefire passes its URL as
 * system property {@code test.solr.url}. Tests delete the whole index after every test, so only local or sidecar URLs are
 * accepted.
 */
public final class TestSolr {

    /** System property that holds the Solr URL. */
    public static final String URL_PROPERTY = "test.solr.url";
    /** Command that starts the sidecar locally. */
    public static final String START_COMMAND = "docker compose up -d --wait test-solr";

    private static final String DEFAULT_URL = "http://localhost:18983/solr/current";
    private static final Set<String> ALLOWED_HOSTS = Set.of("localhost", "127.0.0.1", "test-solr");
    private static final String SOLR_URL_ELEMENT = "<solrUrl>[^<]*</solrUrl>";

    private TestSolr() {
    }

    /**
     * Returns the URL of the test Solr core.
     *
     * @return value of {@code test.solr.url}, or {@code http://localhost:18983/solr/current}
     * @should default to localhost port 18983
     * @should use system property
     */
    public static String url() {
        return System.getProperty(URL_PROPERTY, DEFAULT_URL);
    }

    /**
     * Checks whether tests may write to (and clear) the Solr core at the given URL.
     *
     * <p>Only the host counts, also for a URL passed as system property, so that no setting can point the tests at a real index.
     *
     * @param url Solr core URL
     * @return true for http URLs on localhost, 127.0.0.1 or the compose service {@code test-solr}
     * @should reject foreign host
     * @should reject foreign host even when set as property
     * @should accept compose service name
     * @should accept loopback address
     */
    public static boolean isAllowedTestUrl(String url) {
        if (url == null) {
            return false;
        }
        try {
            URI uri = new URI(url);
            return "http".equals(uri.getScheme()) && ALLOWED_HOSTS.contains(uri.getHost());
        } catch (URISyntaxException e) {
            return false;
        }
    }

    /**
     * Writes the test indexer configuration with {@link #url()} as Solr URL to {@code target/}.
     *
     * <p>A file instead of an in-memory override, because the configuration reloads itself from its file and several tests create their
     * own instances from the path.
     *
     * @return absolute path of the written configuration
     */
    static String testConfigPath() {
        try {
            return writeConfig(Paths.get("src/test/resources/config_indexer.test.xml"), Paths.get("target/test-config/config_indexer.test.xml"))
                    .toAbsolutePath()
                    .toString();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Copies an indexer configuration and sets its Solr URL to {@link #url()}.
     *
     * @param source configuration to copy
     * @param target file to write
     * @return target
     * @throws IOException if reading or writing fails
     * @should replace solr url and keep everything else
     */
    static Path writeConfig(Path source, Path target) throws IOException {
        String content = Files.readString(source, StandardCharsets.UTF_8)
                .replaceAll(SOLR_URL_ELEMENT, Matcher.quoteReplacement("<solrUrl>" + url() + "</solrUrl>"));
        Files.createDirectories(target.toAbsolutePath().getParent());
        return Files.writeString(target, content, StandardCharsets.UTF_8);
    }
}
