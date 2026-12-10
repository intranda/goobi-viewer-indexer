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
     * @param url Solr core URL
     * @return true for localhost, the compose service {@code test-solr} and the configured test URL
     * @should reject foreign host
     * @should accept compose service name
     */
    public static boolean isAllowedTestUrl(String url) {
        return url != null && (url.startsWith("http://localhost:") || url.startsWith("http://test-solr:") || url.equals(url()));
    }
}
