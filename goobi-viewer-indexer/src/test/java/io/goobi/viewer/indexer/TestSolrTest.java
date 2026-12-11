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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Resources;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class TestSolrTest {

    private String previousUrl;

    @BeforeEach
    void setUp() {
        previousUrl = System.getProperty(TestSolr.URL_PROPERTY);
    }

    @AfterEach
    void tearDown() {
        // Restore instead of clear: later test classes in this JVM read the URL passed by Surefire
        if (previousUrl == null) {
            System.clearProperty(TestSolr.URL_PROPERTY);
        } else {
            System.setProperty(TestSolr.URL_PROPERTY, previousUrl);
        }
    }

    /**
     * @see TestSolr#url()
     * @verifies default to localhost port 18983
     */
    @Test
    void url_shouldDefaultToLocalhostPort18983() {
        System.clearProperty(TestSolr.URL_PROPERTY);
        assertEquals("http://localhost:18983/solr/current", TestSolr.url());
    }

    /**
     * @see TestSolr#url()
     * @verifies use system property
     */
    @Test
    void url_shouldUseSystemProperty() {
        System.setProperty(TestSolr.URL_PROPERTY, "http://test-solr:8983/solr/current");
        assertEquals("http://test-solr:8983/solr/current", TestSolr.url());
    }

    /**
     * @see TestSolr#isAllowedTestUrl(String)
     * @verifies reject foreign host
     */
    @Test
    void isAllowedTestUrl_shouldRejectForeignHost() {
        assertFalse(TestSolr.isAllowedTestUrl("https://viewer-testing-index.goobi.io/solr/indexer-testing"));
    }

    /**
     * @see TestSolr#isAllowedTestUrl(String)
     * @verifies accept compose service name
     */
    @Test
    void isAllowedTestUrl_shouldAcceptComposeServiceName() {
        assertTrue(TestSolr.isAllowedTestUrl("http://test-solr:8983/solr/current"));
    }

    /**
     * @see TestSolr#isAllowedTestUrl(String)
     * @verifies reject foreign host even when set as property
     */
    @Test
    void isAllowedTestUrl_shouldRejectForeignHostEvenWhenSetAsProperty() {
        System.setProperty(TestSolr.URL_PROPERTY, "https://customer.example.org/solr/collection1");
        assertFalse(TestSolr.isAllowedTestUrl(TestSolr.url()));
    }

    /**
     * @see TestSolr#isAllowedTestUrl(String)
     * @verifies accept loopback address
     */
    @Test
    void isAllowedTestUrl_shouldAcceptLoopbackAddress() {
        assertTrue(TestSolr.isAllowedTestUrl("http://127.0.0.1:18984/solr/current"));
    }

    /**
     * @see TestSolr#writeConfig(Path,Path)
     * @verifies replace solr url and keep everything else
     */
    @Test
    void writeConfig_shouldReplaceSolrUrlAndKeepEverythingElse(@TempDir Path dir) throws Exception {
        System.setProperty(TestSolr.URL_PROPERTY, "http://test-solr:8983/solr/current");
        Path source = dir.resolve("source.xml");
        Files.writeString(source, "<config>\n  <init>\n    <solrUrl>http://localhost:18983/solr/current</solrUrl>\n"
                + "    <viewerUrl>http://localhost:8080/viewer/</viewerUrl>\n  </init>\n</config>\n", StandardCharsets.UTF_8);

        Path written = TestSolr.writeConfig(source, dir.resolve("out/config.xml"));

        assertEquals("<config>\n  <init>\n    <solrUrl>http://test-solr:8983/solr/current</solrUrl>\n"
                + "    <viewerUrl>http://localhost:8080/viewer/</viewerUrl>\n  </init>\n</config>\n",
                Files.readString(written, StandardCharsets.UTF_8));
    }
}
