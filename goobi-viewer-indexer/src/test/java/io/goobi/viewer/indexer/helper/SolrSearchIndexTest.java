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
package io.goobi.viewer.indexer.helper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.SolrInputDocument;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.goobi.viewer.indexer.AbstractSolrEnabledTest;
import io.goobi.viewer.indexer.MetsIndexer;
import io.goobi.viewer.indexer.SolrIndexerDaemon;
import io.goobi.viewer.indexer.exceptions.SolrUnavailableException;
import io.goobi.viewer.indexer.model.IndexingResult;
import io.goobi.viewer.indexer.model.LuceneField;
import io.goobi.viewer.indexer.model.SolrConstants;
import io.goobi.viewer.indexer.model.SolrConstants.DocType;

class SolrSearchIndexTest extends AbstractSolrEnabledTest {

    /** Logger for this class. */
    private static final Logger logger = LogManager.getLogger(SolrSearchIndexTest.class);

    private SolrClient client;

    private SolrSearchIndex searchIndex;

    @Override
    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();

        String solrUrl = SolrIndexerDaemon.getInstance().getConfiguration().getConfiguration("solrUrl");
        client = SolrSearchIndex.getNewSolrClient(solrUrl);
        searchIndex = new SolrSearchIndex(client);
    }

    @Override
    @AfterEach
    public void tearDown() throws Exception {
        {
            Path indexerFolder = Paths.get("target/indexer");
            if (Files.isDirectory(indexerFolder)) {
                logger.info("Deleting {}...", indexerFolder);
                FileUtils.deleteDirectory(indexerFolder.toFile());
            }
            Assertions.assertFalse(Files.isDirectory(indexerFolder));
        }
        {
            Path viewerRootFolder = Paths.get("target/viewer");
            if (Files.isDirectory(viewerRootFolder)) {
                logger.info("Deleting {}...", viewerRootFolder);
                FileUtils.deleteDirectory(viewerRootFolder.toFile());
                Assertions.assertFalse(Files.isDirectory(viewerRootFolder));
            }
            Assertions.assertFalse(Files.isDirectory(viewerRootFolder));
        }

        // Delete all data after every test
        if (searchIndex != null && searchIndex.deleteByQuery("*:*")) {
            searchIndex.commit(false);
            logger.debug("Index cleared");
        }

        if (client != null) {
            client.close();
        }
    }

    /**
     * @see SolrSearchIndex#deleteDocuments(List)
     * @verifies return false if id list empty
     */
    @Test
    void deleteDocuments_shouldReturnFalseIfIdListEmpty() throws Exception {
        SolrSearchIndex sh = new SolrSearchIndex(client);
        Assertions.assertFalse(sh.deleteDocuments(Collections.emptyList()));
    }

    /**
     * @see SolrSearchIndex#getSolrSchemaDocument(String)
     * @verifies return schema document correctly
     */
    @Test
    void getSolrSchemaDocument_shouldReturnSchemaDocumentCorrectly() throws Exception {
        org.jdom2.Document doc = SolrSearchIndex.getSolrSchemaDocument(SolrIndexerDaemon.getInstance().getConfiguration().getSolrUrl());
        Assertions.assertNotNull(doc);
        Assertions.assertEquals("schema", doc.getRootElement().getName());
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies create new document with all values if none exists
     */
    @Test
    void checkAndCreateGroupDoc_shouldCreateNewDocumentWithAllValuesIfNoneExists() {
        Map<String, List<String>> moreMetadata = new HashMap<>();
        moreMetadata.put("MD_SHELFMARK", List.of("shelfmark"));
        moreMetadata.put("MD_TITLE", List.of("title"));
        SolrInputDocument doc = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", moreMetadata, null);
        Assertions.assertNotNull(doc);
        Assertions.assertEquals(SolrSearchIndex.getGroupDocIddoc("id10T"), doc.getFieldValue(SolrConstants.IDDOC));
        Long timestamp = (Long) doc.getFieldValue(SolrConstants.DATECREATED);
        Assertions.assertNotNull(timestamp);
        Assertions.assertEquals(timestamp, doc.getFieldValue(SolrConstants.DATEUPDATED));
        Assertions.assertEquals(DocType.GROUP.name(), doc.getFieldValue(SolrConstants.DOCTYPE));
        Assertions.assertEquals("id10T", doc.getFieldValue(SolrConstants.PI));
        Assertions.assertEquals(SolrConstants.PREFIX_GROUPID + "TEST", doc.getFieldValue(SolrConstants.GROUPTYPE));
        Assertions.assertEquals("shelfmark", doc.getFieldValue("MD_SHELFMARK"));
        Assertions.assertEquals("title", doc.getFieldValue("MD_TITLE"));
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies create updated document with all values if one already exists
     */
    @Test
    void checkAndCreateGroupDoc_shouldCreateUpdatedDocumentWithAllValuesIfOneAlreadyExists() throws Exception {
        Map<String, List<String>> moreMetadata = new HashMap<>();
        moreMetadata.put("MD_SHELFMARK", List.of("old_shelfmark"));
        moreMetadata.put("MD_TITLE", List.of("old_title"));
        SolrInputDocument doc = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", moreMetadata, null);
        Assertions.assertNotNull(doc);
        searchIndex.writeToIndex(doc);
        searchIndex.commit(false);

        moreMetadata = new HashMap<>();
        moreMetadata.put("MD_SHELFMARK", List.of("new_shelfmark"));
        moreMetadata.put("MD_TITLE", List.of("new_title"));
        SolrInputDocument doc2 = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", moreMetadata, null);
        Assertions.assertNotNull(doc2);
        Assertions.assertEquals(doc.getFieldValue(SolrConstants.IDDOC), doc2.getFieldValue(SolrConstants.IDDOC));
        Assertions.assertEquals(doc.getFieldValue(SolrConstants.DATECREATED), doc2.getFieldValue(SolrConstants.DATECREATED));
        Assertions.assertNotEquals(doc.getFieldValue(SolrConstants.DATEUPDATED), doc2.getFieldValue(SolrConstants.DATEUPDATED));
        Assertions.assertEquals(DocType.GROUP.name(), doc2.getFieldValue(SolrConstants.DOCTYPE));
        Assertions.assertEquals("id10T", doc2.getFieldValue(SolrConstants.PI));
        Assertions.assertEquals(SolrConstants.PREFIX_GROUPID + "TEST", doc2.getFieldValue(SolrConstants.GROUPTYPE));
        Assertions.assertEquals("new_shelfmark", doc2.getFieldValue("MD_SHELFMARK"));
        Assertions.assertEquals("new_title", doc2.getFieldValue("MD_TITLE"));
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies keep thumbnail of existing group doc if no new thumbnail given
     */
    @Test
    void checkAndCreateGroupDoc_shouldKeepThumbnailOfExistingGroupDocIfNoNewThumbnailGiven() throws Exception {
        Map<String, List<String>> moreMetadata = new HashMap<>();
        moreMetadata.put(SolrConstants.THUMBNAIL, List.of("member1/teaser.jpg"));
        SolrInputDocument doc = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", moreMetadata, null);
        Assertions.assertNotNull(doc);
        searchIndex.writeToIndex(doc);
        searchIndex.commit(false);

        // Another member of the same group without a teaser image
        moreMetadata = new HashMap<>();
        moreMetadata.put("MD_TITLE", List.of("title"));
        SolrInputDocument doc2 = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", moreMetadata, null);
        Assertions.assertNotNull(doc2);
        Assertions.assertEquals("member1/teaser.jpg", doc2.getFieldValue(SolrConstants.THUMBNAIL));
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies replace thumbnail of existing group doc if new thumbnail given
     */
    @Test
    void checkAndCreateGroupDoc_shouldReplaceThumbnailOfExistingGroupDocIfNewThumbnailGiven() throws Exception {
        Map<String, List<String>> moreMetadata = new HashMap<>();
        moreMetadata.put(SolrConstants.THUMBNAIL, List.of("member1/teaser.jpg"));
        SolrInputDocument doc = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", moreMetadata, null);
        Assertions.assertNotNull(doc);
        searchIndex.writeToIndex(doc);
        searchIndex.commit(false);

        moreMetadata = new HashMap<>();
        moreMetadata.put(SolrConstants.THUMBNAIL, List.of("member2/teaser.jpg"));
        SolrInputDocument doc2 = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", moreMetadata, null);
        Assertions.assertNotNull(doc2);
        Assertions.assertEquals("member2/teaser.jpg", doc2.getFieldValue(SolrConstants.THUMBNAIL));
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies add default field
     */
    @Test
    void checkAndCreateGroupDoc_shouldAddDefaultField() {
        Map<String, List<String>> moreMetadata = new HashMap<>();
        moreMetadata.put("MD_SHELFMARK", List.of("shelfmark"));
        moreMetadata.put("MD_TITLE", List.of("title"));
        SolrInputDocument doc =
                searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", moreMetadata, null);
        Assertions.assertNotNull(doc);
        Assertions.assertEquals(DocType.GROUP.name(), doc.getFieldValue(SolrConstants.DOCTYPE));
        String defaultValue = (String) doc.getFieldValue(SolrConstants.DEFAULT);
        Assertions.assertNotNull(defaultValue);
        Assertions.assertTrue(defaultValue.contains("id10T"));
        Assertions.assertTrue(defaultValue.contains("shelfmark"));
        Assertions.assertTrue(defaultValue.contains("title"));
    }

    /**
     * @see SolrSearchIndex#getGroupDocIddoc(String)
     * @verifies return same value for same group id
     */
    @Test
    void getGroupDocIddoc_shouldReturnSameValueForSameGroupId() {
        Assertions.assertEquals(SolrSearchIndex.getGroupDocIddoc("id10T"), SolrSearchIndex.getGroupDocIddoc("id10T"));
    }

    /**
     * @see SolrSearchIndex#getGroupDocIddoc(String)
     * @verifies return different values for different group ids
     */
    @Test
    void getGroupDocIddoc_shouldReturnDifferentValuesForDifferentGroupIds() {
        Assertions.assertNotEquals(SolrSearchIndex.getGroupDocIddoc("id10T"), SolrSearchIndex.getGroupDocIddoc("id11T"));
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies use same iddoc for same group id if previous doc not yet committed
     */
    @Test
    void checkAndCreateGroupDoc_shouldUseSameIddocForSameGroupIdIfPreviousDocNotYetCommitted() throws Exception {
        // Two records of a new group indexed concurrently (or within one commit batch): neither sees the other's group doc
        SolrInputDocument doc1 = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", null, null);
        SolrInputDocument doc2 = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", null, null);
        Assertions.assertEquals(doc1.getFieldValue(SolrConstants.IDDOC), doc2.getFieldValue(SolrConstants.IDDOC));
        searchIndex.writeToIndex(doc1);
        searchIndex.writeToIndex(doc2);
        searchIndex.commit(false);
        Assertions.assertEquals(1, searchIndex.getNumHits("+" + SolrConstants.PI + ":id10T +" + SolrConstants.DOCTYPE + ":" + DocType.GROUP.name()));
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies collect iddocs of existing group docs with different iddoc
     */
    @Test
    void checkAndCreateGroupDoc_shouldCollectIddocsOfExistingGroupDocsWithDifferentIddoc() throws Exception {
        // Duplicate group docs with random IDDOCs, as created by older versions
        List<String> oldIddocs = Arrays.asList(UUID.randomUUID().toString(), UUID.randomUUID().toString());
        for (String oldIddoc : oldIddocs) {
            searchIndex.writeToIndex(createOldGroupDoc(oldIddoc, "id10T", 1000L));
        }
        searchIndex.commit(false);

        Set<String> obsoleteIddocs = new HashSet<>();
        SolrInputDocument doc = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", null, obsoleteIddocs);
        Assertions.assertEquals(SolrSearchIndex.getGroupDocIddoc("id10T"), doc.getFieldValue(SolrConstants.IDDOC));
        Assertions.assertEquals(new HashSet<>(oldIddocs), obsoleteIddocs);

        // Once written, the doc with the derived IDDOC is not obsolete itself
        searchIndex.deleteDocuments(new ArrayList<>(obsoleteIddocs));
        searchIndex.writeToIndex(doc);
        searchIndex.commit(false);
        obsoleteIddocs.clear();
        searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", null, obsoleteIddocs);
        Assertions.assertTrue(obsoleteIddocs.isEmpty());
        Assertions.assertEquals(1, searchIndex.getNumHits("+" + SolrConstants.PI + ":id10T +" + SolrConstants.DOCTYPE + ":" + DocType.GROUP.name()));
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies keep earliest creation date of existing group docs
     */
    @Test
    void checkAndCreateGroupDoc_shouldKeepEarliestCreationDateOfExistingGroupDocs() throws Exception {
        searchIndex.writeToIndex(createOldGroupDoc(UUID.randomUUID().toString(), "id10T", 2000L));
        searchIndex.writeToIndex(createOldGroupDoc(UUID.randomUUID().toString(), "id10T", 1000L));
        searchIndex.commit(false);

        SolrInputDocument doc = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", null, null);
        Assertions.assertEquals(1000L, doc.getFieldValue(SolrConstants.DATECREATED));
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies ignore non group docs with same pi
     */
    @Test
    void checkAndCreateGroupDoc_shouldIgnoreNonGroupDocsWithSamePi() throws Exception {
        SolrInputDocument recordDoc = new SolrInputDocument();
        recordDoc.setField(SolrConstants.IDDOC, UUID.randomUUID().toString());
        recordDoc.setField(SolrConstants.PI, "id10T");
        recordDoc.setField(SolrConstants.PI_TOPSTRUCT, "id10T");
        recordDoc.setField(SolrConstants.DOCTYPE, DocType.DOCSTRCT.name());
        searchIndex.writeToIndex(recordDoc);
        searchIndex.commit(false);

        Set<String> obsoleteIddocs = new HashSet<>();
        SolrInputDocument doc = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", null, obsoleteIddocs);
        Assertions.assertEquals(SolrSearchIndex.getGroupDocIddoc("id10T"), doc.getFieldValue(SolrConstants.IDDOC));
        Assertions.assertTrue(obsoleteIddocs.isEmpty());
    }

    /**
     * @param iddoc
     * @param pi
     * @param dateCreated
     * @return Group document as written by older versions
     */
    private static SolrInputDocument createOldGroupDoc(String iddoc, String pi, long dateCreated) {
        SolrInputDocument doc = new SolrInputDocument();
        doc.setField(SolrConstants.IDDOC, iddoc);
        doc.setField(SolrConstants.GROUPFIELD, iddoc);
        doc.setField(SolrConstants.DOCTYPE, DocType.GROUP.name());
        doc.setField(SolrConstants.PI, pi);
        doc.setField(SolrConstants.PI_TOPSTRUCT, pi);
        doc.setField(SolrConstants.DATECREATED, dateCreated);
        return doc;
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies add access conditions
     */
    @Test
    void checkAndCreateGroupDoc_shouldAddAccessConditions() {
        SolrInputDocument doc =
                searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", null, null);
        Assertions.assertNotNull(doc);
        Assertions.assertEquals(SolrConstants.OPEN_ACCESS_VALUE, doc.getFieldValue(SolrConstants.ACCESSCONDITION));
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies not add thumbnail to default field
     */
    @Test
    void checkAndCreateGroupDoc_shouldNotAddThumbnailToDefaultField() {
        Map<String, List<String>> moreMetadata = new HashMap<>();
        moreMetadata.put("MD_TITLE", List.of("title"));
        moreMetadata.put(SolrConstants.THUMBNAIL, List.of("https://example.com/podcast.jpg"));
        SolrInputDocument doc = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", moreMetadata, null);
        Assertions.assertNotNull(doc);
        Assertions.assertEquals("https://example.com/podcast.jpg", doc.getFieldValue(SolrConstants.THUMBNAIL));
        String defaultValue = (String) doc.getFieldValue(SolrConstants.DEFAULT);
        Assertions.assertNotNull(defaultValue);
        Assertions.assertTrue(defaultValue.contains("title"));
        Assertions.assertFalse(defaultValue.contains("podcast.jpg"));
    }

    /**
     * @see SolrSearchIndex#checkAndCreateGroupDoc(String,String,Map,Collection)
     * @verifies add all values of multi valued fields
     */
    @Test
    void checkAndCreateGroupDoc_shouldAddAllValuesOfMultiValuedFields() {
        Map<String, List<String>> moreMetadata = new HashMap<>();
        moreMetadata.put("MD_SUBJECT", List.of("Arts", "Books"));
        SolrInputDocument doc = searchIndex.checkAndCreateGroupDoc(SolrConstants.PREFIX_GROUPID + "TEST", "id10T", moreMetadata, null);
        Assertions.assertNotNull(doc);
        Assertions.assertEquals(List.of("Arts", "Books"), new ArrayList<>(doc.getFieldValues("MD_SUBJECT")));
        String defaultValue = (String) doc.getFieldValue(SolrConstants.DEFAULT);
        Assertions.assertTrue(defaultValue.contains("Arts"));
        Assertions.assertTrue(defaultValue.contains("Books"));
    }

    /**
     * @see SolrSearchIndex#updateDoc(SolrDocument,Map)
     * @verifies update doc correctly
     */
    @Test
    void updateDoc_shouldUpdateDocCorrectly() throws Exception {
        String iddoc = "12345";

        {
            // Create original doc
            SolrInputDocument doc = new SolrInputDocument();
            doc.addField(SolrConstants.IDDOC, iddoc);
            doc.addField(SolrConstants.GROUPFIELD, iddoc);
            doc.addField(SolrConstants.FULLTEXT, "fulltext");
            doc.addField("MD_FULLTEXT", "fulltext");
            doc.addField(SolrConstants.DATEUPDATED, System.currentTimeMillis());
            doc.addField(SolrConstants.PI_TOPSTRUCT, "PPN123");
            searchIndex.writeToIndex(doc);
            searchIndex.commit(false);
        }
        {
            // Update doc
            SolrDocumentList ret = searchIndex.search(SolrConstants.IDDOC + ":" + iddoc, null);
            Assertions.assertNotNull(ret);
            Assertions.assertFalse(ret.isEmpty());
            SolrDocument doc = ret.get(0);
            Assertions.assertEquals(iddoc, doc.getFieldValue(SolrConstants.IDDOC));
            Assertions.assertEquals(1, doc.getFieldValues(SolrConstants.DATEUPDATED).size());

            Map<String, Map<String, Object>> partialUpdates = new HashMap<>();
            {
                Map<String, Object> update = new HashMap<>();
                update.put("set", "new fulltext");
                partialUpdates.put(SolrConstants.FULLTEXT, update);
                partialUpdates.put("MD_FULLTEXT", update);
            }
            {
                Map<String, Object> update = new HashMap<>();
                update.put("add", System.currentTimeMillis());
                partialUpdates.put(SolrConstants.DATEUPDATED, update);
            }
            searchIndex.updateDoc(doc, partialUpdates);
        }
        {
            // Fetch and check updated doc
            SolrDocumentList ret = searchIndex.search(SolrConstants.IDDOC + ":" + iddoc, null);
            Assertions.assertNotNull(ret);
            Assertions.assertFalse(ret.isEmpty());
            SolrDocument doc = ret.get(0);
            Assertions.assertEquals(iddoc, doc.getFieldValue(SolrConstants.IDDOC));
            Assertions.assertEquals("new fulltext", doc.getFieldValues("MD_FULLTEXT").iterator().next());
            Assertions.assertEquals(2, doc.getFieldValues(SolrConstants.DATEUPDATED).size());
            Assertions.assertEquals("PPN123", doc.getFieldValue(SolrConstants.PI_TOPSTRUCT));
        }
    }

    /**
     * @see SolrSearchIndex#createDocument(List)
     * @verifies skip fields correctly
     */
    @Test
    void createDocument_shouldSkipFieldsCorrectly() {
        List<LuceneField> luceneFields = new ArrayList<>(2);
        luceneFields.add(new LuceneField("foo", "bar"));
        luceneFields.add(new LuceneField("skip", "me"));
        luceneFields.get(1).setSkip(true);

        SolrInputDocument doc = SolrSearchIndex.createDocument(luceneFields);
        Assertions.assertNotNull(doc);
        Assertions.assertEquals("bar", doc.getFieldValue("foo"));
        Assertions.assertFalse(doc.containsKey("skip"));
    }

    /**
     * @see SolrSearchIndex#getBooleanFieldName(String)
     * @verifies boolify field correctly
     */
    @Test
    void getBooleanFieldName_shouldBoolifyFieldCorrectly() {
        Assertions.assertEquals("BOOL_FOO", SolrSearchIndex.getBooleanFieldName("FOO"));
        Assertions.assertEquals("BOOL_FOO", SolrSearchIndex.getBooleanFieldName("MD_FOO"));
        Assertions.assertEquals("BOOL_FOO", SolrSearchIndex.getBooleanFieldName("MDNUM_FOO"));
        Assertions.assertEquals("BOOL_FOO", SolrSearchIndex.getBooleanFieldName("SORT_FOO"));
    }

    /**
     * @see SolrSearchIndex#checkDuplicateFieldValues(List,List)
     * @verifies return correct identifiers
     */
    @Test
    void checkDuplicateFieldValues_shouldReturnCorrectIdentifiers() throws Exception {
        hotfolder = new Hotfolder(SolrIndexerDaemon.getInstance().getConfiguration().getHotfolderPath());

        IndexingResult result =
                new MetsIndexer(hotfolder).index(Paths.get("src/test/resources/METS/H030001_mets.xml"), new HashMap<>(), null, 1, false);
        Assertions.assertNull(result.getError());
        result = new MetsIndexer(hotfolder).index(Paths.get("src/test/resources/METS/AC06736966.xml"), new HashMap<>(), null, 1, false);
        Assertions.assertNull(result.getError());
        Set<String> duplicates = SolrIndexerDaemon.getInstance()
                .getSearchIndex()
                .checkDuplicateFieldValues(Collections.singletonList(SolrConstants.PI_TOPSTRUCT), Arrays.asList("AC06736966", "H030001"), null);
        Assertions.assertEquals(2, duplicates.size());
        Assertions.assertTrue(duplicates.contains("H030001"));
        Assertions.assertTrue(duplicates.contains("AC06736966"));
    }

    /**
     * @see SolrSearchIndex#checkDuplicateFieldValues(List,List,String)
     * @verifies ignore records that match skipPi
     */
    @Test
    void checkDuplicateFieldValues_shouldIgnoreRecordsThatMatchSkipPi() throws Exception {
        hotfolder = new Hotfolder(SolrIndexerDaemon.getInstance().getConfiguration().getHotfolderPath());

        IndexingResult result =
                new MetsIndexer(hotfolder).index(Paths.get("src/test/resources/METS/H030001_mets.xml"), new HashMap<>(), null, 1, false);
        Assertions.assertNull(result.getError());
        result = new MetsIndexer(hotfolder).index(Paths.get("src/test/resources/METS/AC06736966.xml"), new HashMap<>(), null, 1, false);
        Assertions.assertNull(result.getError());
        Set<String> duplicates = SolrIndexerDaemon.getInstance()
                .getSearchIndex()
                .checkDuplicateFieldValues(Collections.singletonList(SolrConstants.PI_TOPSTRUCT), Arrays.asList("AC06736966", "H030001"),
                        "AC06736966");
        Assertions.assertEquals(1, duplicates.size());
        Assertions.assertTrue(duplicates.contains("H030001"));
    }

    /**
     * @see SolrSearchIndex#search(String,List)
     * @verifies return all hits
     */
    @Test
    void search_shouldReturnAllHits() throws Exception {
        for (int i = 1; i <= 3; i++) {
            SolrInputDocument doc = new SolrInputDocument();
            doc.addField(SolrConstants.IDDOC, "SEARCHTEST" + i);
            doc.addField(SolrConstants.GROUPFIELD, "SEARCHTEST" + i);
            doc.addField(SolrConstants.PI_TOPSTRUCT, "PPN_SEARCHTEST");
            searchIndex.writeToIndex(doc);
        }
        searchIndex.commit(false);

        SolrDocumentList result = searchIndex.search(SolrConstants.PI_TOPSTRUCT + ":PPN_SEARCHTEST", Collections.singletonList(SolrConstants.IDDOC));
        Assertions.assertEquals(3, result.getNumFound());
        Assertions.assertEquals(3, result.size());
    }

    /**
     * @see SolrSearchIndex#search(String,List)
     * @verifies return empty list if no hits
     */
    @Test
    void search_shouldReturnEmptyListIfNoHits() throws Exception {
        SolrDocumentList result = searchIndex.search(SolrConstants.PI_TOPSTRUCT + ":PPN_DOES_NOT_EXIST", null);
        Assertions.assertNotNull(result);
        Assertions.assertEquals(0, result.getNumFound());
        Assertions.assertTrue(result.isEmpty());
    }

    /**
     * @see SolrSearchIndex#isTransient(SolrException)
     * @verifies return true for server errors and unavailable collection
     */
    @Test
    void isTransient_shouldReturnTrueForServerErrorsAndUnavailableCollection() {
        Assertions.assertTrue(SolrSearchIndex.isTransient(new SolrException(ErrorCode.SERVICE_UNAVAILABLE, "Cannot talk to ZooKeeper")));
        Assertions.assertTrue(SolrSearchIndex.isTransient(new SolrException(ErrorCode.SERVER_ERROR, "Error reading collection properties")));
        Assertions.assertTrue(SolrSearchIndex.isTransient(new SolrException(ErrorCode.NOT_FOUND, "Searching for Solr?")));
        Assertions.assertTrue(SolrSearchIndex.isTransient(new SolrException(ErrorCode.TOO_MANY_REQUESTS, "slow down")));
        Assertions.assertTrue(SolrSearchIndex.isTransient(new SolrException(ErrorCode.UNKNOWN, "unknown")));
    }

    /**
     * @see SolrSearchIndex#isTransient(SolrException)
     * @verifies return false for rejected requests
     */
    @Test
    void isTransient_shouldReturnFalseForRejectedRequests() {
        Assertions.assertFalse(SolrSearchIndex.isTransient(new SolrException(ErrorCode.BAD_REQUEST, "unknown field")));
        Assertions.assertFalse(SolrSearchIndex.isTransient(new SolrException(ErrorCode.CONFLICT, "version conflict")));
    }

    /**
     * @see SolrSearchIndex#execute(String,SolrSearchIndex.SolrOperation)
     * @verifies return result after transient failure
     */
    @Test
    void execute_shouldReturnResultAfterTransientFailure() {
        searchIndex.setRetryPolicy(3, 1);
        AtomicInteger attempts = new AtomicInteger();
        String result = searchIndex.execute("test", () -> {
            if (attempts.incrementAndGet() == 1) {
                throw new SolrException(ErrorCode.SERVICE_UNAVAILABLE, "Cannot talk to ZooKeeper - Updates are disabled.");
            }
            return "ok";
        });
        Assertions.assertEquals("ok", result);
        Assertions.assertEquals(2, attempts.get());
        Assertions.assertFalse(searchIndex.isUnavailable());
    }

    /**
     * @see SolrSearchIndex#execute(String,SolrSearchIndex.SolrOperation)
     * @verifies throw permanent solr error immediately
     */
    @Test
    void execute_shouldThrowPermanentSolrErrorImmediately() {
        searchIndex.setRetryPolicy(3, 1);
        AtomicInteger attempts = new AtomicInteger();
        SolrException e = Assertions.assertThrows(SolrException.class, () -> searchIndex.execute("test", () -> {
            attempts.incrementAndGet();
            throw new SolrException(ErrorCode.BAD_REQUEST, "unknown field");
        }));
        Assertions.assertEquals(400, e.code());
        Assertions.assertEquals(1, attempts.get());
        Assertions.assertFalse(searchIndex.isUnavailable());
    }

    /**
     * @see SolrSearchIndex#execute(String,SolrSearchIndex.SolrOperation)
     * @verifies throw SolrUnavailableException after all attempts failed
     */
    @Test
    void execute_shouldThrowSolrUnavailableExceptionAfterAllAttemptsFailed() {
        searchIndex.setRetryPolicy(3, 1);
        AtomicInteger attempts = new AtomicInteger();
        Assertions.assertThrows(SolrUnavailableException.class, () -> searchIndex.execute("test", () -> {
            attempts.incrementAndGet();
            throw new IOException("Connection refused");
        }));
        Assertions.assertEquals(3, attempts.get());
        Assertions.assertTrue(searchIndex.isUnavailable());
    }

    /**
     * 
     * @param pi
     * @return Minimal document of the record with the given PI
     */
    private static SolrInputDocument createRecordDoc(String pi) {
        SolrInputDocument doc = new SolrInputDocument();
        String iddoc = UUID.randomUUID().toString();
        doc.addField(SolrConstants.IDDOC, iddoc);
        doc.addField(SolrConstants.GROUPFIELD, iddoc);
        doc.addField(SolrConstants.DATEUPDATED, System.currentTimeMillis());
        doc.addField(SolrConstants.PI_TOPSTRUCT, pi);
        return doc;
    }

    /**
     * @see SolrSearchIndex#commitIfUncommitted(String)
     * @verifies commit if record has uncommitted docs
     */
    @Test
    void commitIfUncommitted_shouldCommitIfRecordHasUncommittedDocs() throws Exception {
        searchIndex.writeToIndex(createRecordDoc("UNCOMMITTED_TEST_1"));
        Assertions.assertTrue(searchIndex.isUncommitted("UNCOMMITTED_TEST_1"));

        searchIndex.commitIfUncommitted("UNCOMMITTED_TEST_1");
        Assertions.assertFalse(searchIndex.isUncommitted("UNCOMMITTED_TEST_1"));
        Assertions.assertEquals(1, searchIndex.search(SolrConstants.PI_TOPSTRUCT + ":UNCOMMITTED_TEST_1", null).size());
    }

    /**
     * @see SolrSearchIndex#commitIfUncommitted(String)
     * @verifies not commit if record has no uncommitted docs
     */
    @Test
    void commitIfUncommitted_shouldNotCommitIfRecordHasNoUncommittedDocs() throws Exception {
        searchIndex.writeToIndex(Collections.singletonList(createRecordDoc("UNCOMMITTED_TEST_2")));
        searchIndex.commitIfUncommitted("UNCOMMITTED_TEST_3");
        Assertions.assertTrue(searchIndex.isUncommitted("UNCOMMITTED_TEST_2"), "another record's docs must not have been committed");

        // Draining also commits records that are only known as uncommitted
        searchIndex.commitPending();
        Assertions.assertFalse(searchIndex.isUncommitted("UNCOMMITTED_TEST_2"));
    }
}
