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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.SolrInputDocument;
import org.jdom2.Document;
import org.jdom2.Element;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.goobi.viewer.indexer.helper.Hotfolder;
import io.goobi.viewer.indexer.helper.JDomXP;
import io.goobi.viewer.indexer.helper.JDomXP.FileFormat;
import io.goobi.viewer.indexer.helper.MetadataHelper;
import io.goobi.viewer.indexer.helper.SolrSearchIndex;
import io.goobi.viewer.indexer.model.GroupedMetadata;
import io.goobi.viewer.indexer.model.IndexObject;
import io.goobi.viewer.indexer.model.IndexingResult;
import io.goobi.viewer.indexer.model.LuceneField;
import io.goobi.viewer.indexer.model.PhysicalElement;
import io.goobi.viewer.indexer.model.SolrConstants;
import io.goobi.viewer.indexer.model.SolrConstants.DocType;
import io.goobi.viewer.indexer.model.datarepository.DataRepository;
import io.goobi.viewer.indexer.model.writestrategy.AbstractWriteStrategy;
import io.goobi.viewer.indexer.model.writestrategy.ISolrWriteStrategy;
import io.goobi.viewer.indexer.model.writestrategy.LazySolrWriteStrategy;

class IndexerTest extends AbstractSolrEnabledTest {

    protected static final String PI_KLEIUNIV = "PPN517154005";

    private Path metsFile;
    private Path lidoFile;
    private static String libraryPath = "";

    @Override
    @BeforeEach
    public void setUp() throws Exception {
        super.setUp();
        hotfolder = new Hotfolder(SolrIndexerDaemon.getInstance().getConfiguration().getHotfolderPath());

        metsFile = Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005.xml");
        assertTrue(Files.isRegularFile(metsFile));
        lidoFile = Paths.get("src/test/resources/LIDO/khm_lido_export.xml");
        assertTrue(Files.isRegularFile(lidoFile));
    }

    @BeforeAll
    static void setUpBeforeClass() throws Exception {
        File libraryFile = new File("src/test/resources/lib/libopenjp2.so");
        libraryPath = System.getProperty("java.library.path");
        System.setProperty("java.library.path", libraryPath + ":" + libraryFile.getParentFile().getAbsolutePath());
    }

    @AfterAll
    static void cleanUpAfterClass() throws Exception {
        if (StringUtils.isNotBlank(libraryPath)) {
            System.setProperty("java.library.path", libraryPath);
        }
    }

    /**
     * @see Indexer#handleError(Path,String,FileFormat)
     * @verifies write log file and copy of mets file into errorMets
     */
    @Test
    void handleError_shouldWriteLogFileAndCopyOfMetsFileIntoErrorMets() throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        indexer.handleError(metsFile, "lorem ipsum dolor sit amet", FileFormat.METS);
        assertTrue(Files.isRegularFile(
                Paths.get(hotfolder.getErrorMets().toString(), FilenameUtils.getBaseName(metsFile.getFileName().toString()) + ".log")));
        assertTrue(Files.isRegularFile(Paths.get(hotfolder.getErrorMets().toString(), metsFile.getFileName().toString())));
    }

    /**
     * @see Indexer#delete(String,boolean,SolrSearchIndex)
     * @verifies throw IllegalArgumentException if pi empty
     */
    @Test
    void delete_shouldThrowIllegalArgumentExceptionIfPiEmpty() throws Exception {
        SolrSearchIndex searchIndex = SolrIndexerDaemon.getInstance().getSearchIndex();
        Assertions.assertThrows(IllegalArgumentException.class, () -> Indexer.delete("", false, searchIndex));
    }

    /**
     * @see Indexer#delete(String,boolean,SolrSearchIndex)
     * @verifies throw IllegalArgumentException if searchIndex null
     */
    @Test
    void delete_shouldThrowIllegalArgumentExceptionIfSearchIndexNull() throws Exception {
        Assertions.assertThrows(IllegalArgumentException.class, () -> Indexer.delete("foo", false, null));
    }

    /**
     * @see Indexer#delete(String,boolean,SolrSearchIndex)
     * @verifies return false if pi not found
     */
    @Test
    void delete_shouldReturnFalseIfPiNotFound() throws Exception {
        Assertions.assertFalse(Indexer.delete("foo", false, SolrIndexerDaemon.getInstance().getSearchIndex()));
    }

    /**
     * @see Indexer#delete(String,boolean)
     * @verifies delete METS record from index completely
     */
    @Test
    void delete_shouldDeleteMETSRecordFromIndexCompletely() throws Exception {
        String pi = PI_KLEIUNIV;
        Map<String, Path> dataFolders = new HashMap<>();
        dataFolders.put(DataRepository.PARAM_MEDIA, Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005_tif"));
        dataFolders.put(DataRepository.PARAM_FULLTEXT, Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005_txt"));
        dataFolders.put(DataRepository.PARAM_TEIWC, Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005_wc"));
        IndexingResult result = new MetsIndexer(hotfolder).index(metsFile, dataFolders, null, 1, false);
        assertEquals(pi + ".xml", result.getRecordFileName());
        assertNull(result.getError());
        {
            SolrDocumentList docList = SolrIndexerDaemon.getInstance().getSearchIndex().search(SolrConstants.PI_TOPSTRUCT + ":" + pi, null);
            assertEquals(22, docList.size());
        }
        assertTrue(Indexer.delete(pi, false, SolrIndexerDaemon.getInstance().getSearchIndex()));
        {
            SolrDocumentList docList = SolrIndexerDaemon.getInstance().getSearchIndex().search(SolrConstants.PI_TOPSTRUCT + ":" + pi, null);
            assertTrue(docList.isEmpty());
        }
    }

    /**
     * @see Indexer#delete(String,boolean)
     * @verifies delete LIDO record from index completely
     */
    @Test
    void delete_shouldDeleteLIDORecordFromIndexCompletely() throws Exception {
        String pi = "V0011127";
        Map<String, Path> dataFolders = new HashMap<>();
        List<Document> lidoDocs = JDomXP.splitLidoFile(lidoFile.toFile());
        IndexingResult result = new LidoIndexer(hotfolder).index(lidoDocs.get(0), dataFolders, null, 1,
                SolrIndexerDaemon.getInstance().getConfiguration().getStringList("init.lido.imageXPath"), false, false);
        assertEquals(pi, result.getPi(), "ERROR: " + result.getError());
        String iddoc;
        {
            SolrDocumentList docList = SolrIndexerDaemon.getInstance().getSearchIndex().search(SolrConstants.PI + ":" + pi, null);
            assertEquals(1, docList.size());
            iddoc = (String) docList.get(0).getFieldValue(SolrConstants.IDDOC);
            assertNotNull(iddoc);
        }
        {
            SolrDocumentList docList =
                    SolrIndexerDaemon.getInstance()
                            .getSearchIndex()
                            .search(SolrConstants.PI_TOPSTRUCT + ":" + pi + " OR " + SolrConstants.IDDOC_OWNER + ":" + iddoc, null);
            assertEquals(3, docList.size());
        }
        assertTrue(Indexer.delete(pi, false, SolrIndexerDaemon.getInstance().getSearchIndex()));
        {
            SolrDocumentList docList =
                    SolrIndexerDaemon.getInstance()
                            .getSearchIndex()
                            .search(SolrConstants.PI_TOPSTRUCT + ":" + pi + " OR " + SolrConstants.IDDOC_OWNER + ":" + iddoc, null);
            assertTrue(docList.isEmpty());
        }
    }

    /**
     * @see Indexer#delete(String,boolean)
     * @verifies leave trace document for METS record if requested
     */
    @Test
    void delete_shouldLeaveTraceDocumentForMETSRecordIfRequested() throws Exception {
        String pi = PI_KLEIUNIV;
        Map<String, Path> dataFolders = new HashMap<>();
        dataFolders.put(DataRepository.PARAM_MEDIA, Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005_tif"));
        dataFolders.put(DataRepository.PARAM_FULLTEXT, Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005_txt"));
        dataFolders.put(DataRepository.PARAM_TEIWC, Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005_wc"));
        IndexingResult result = new MetsIndexer(hotfolder).index(metsFile, dataFolders, null, 1, false);
        assertEquals(pi + ".xml", result.getRecordFileName());
        assertNull(result.getError());
        {
            SolrDocumentList docList = SolrIndexerDaemon.getInstance().getSearchIndex().search(SolrConstants.PI_TOPSTRUCT + ":" + pi, null);
            assertEquals(22, docList.size());
        }
        assertTrue(Indexer.delete(pi, true, SolrIndexerDaemon.getInstance().getSearchIndex()));
        {
            SolrDocumentList docList = SolrIndexerDaemon.getInstance().getSearchIndex().search(SolrConstants.PI + ":" + pi, null);
            assertEquals(1, docList.size());
            SolrDocument doc = docList.get(0);
            assertNotNull(doc.getFieldValue(SolrConstants.DATEDELETED));
            assertNotNull(doc.getFieldValue(SolrConstants.GROUPFIELD));
            assertNotNull(doc.getFieldValues(SolrConstants.IMAGEURN_OAI));
            assertEquals(16, doc.getFieldValues(SolrConstants.IMAGEURN_OAI).size());
            assertEquals(SolrConstants.OPEN_ACCESS_VALUE, SolrSearchIndex.getSingleFieldStringValue(doc, SolrConstants.ACCESSCONDITION));
        }
    }

    /**
     * @see Indexer#delete(String,boolean)
     * @verifies leave trace document for LIDO record if requested
     */
    @Test
    void delete_shouldLeaveTraceDocumentForLIDORecordIfRequested() throws Exception {
        String pi = "V0011127";
        Map<String, Path> dataFolders = new HashMap<>();
        List<Document> lidoDocs = JDomXP.splitLidoFile(lidoFile.toFile());
        IndexingResult result = new LidoIndexer(hotfolder).index(lidoDocs.get(0), dataFolders, null, 1,
                SolrIndexerDaemon.getInstance().getConfiguration().getStringList("init.lido.imageXPath"), false, false);
        assertEquals(pi, result.getPi());
        String iddoc;
        {
            SolrDocumentList docList = SolrIndexerDaemon.getInstance().getSearchIndex().search(SolrConstants.PI + ":" + pi, null);
            assertEquals(1, docList.size());
            iddoc = (String) docList.get(0).getFieldValue(SolrConstants.IDDOC);
            assertNotNull(iddoc);
        }
        {
            SolrDocumentList docList =
                    SolrIndexerDaemon.getInstance()
                            .getSearchIndex()
                            .search(SolrConstants.PI_TOPSTRUCT + ":" + pi + " OR " + SolrConstants.IDDOC_OWNER + ":" + iddoc, null);
            assertEquals(3, docList.size());
        }
        assertTrue(Indexer.delete(pi, true, SolrIndexerDaemon.getInstance().getSearchIndex()));
        {
            SolrDocumentList docList = SolrIndexerDaemon.getInstance().getSearchIndex().search(SolrConstants.PI + ":" + pi, null);
            assertEquals(1, docList.size());
            SolrDocument doc = docList.get(0);
            assertNotNull(doc.getFieldValue(SolrConstants.DATEDELETED));
            assertNotNull(doc.getFieldValue(SolrConstants.GROUPFIELD));
            assertEquals(SolrConstants.OPEN_ACCESS_VALUE, SolrSearchIndex.getSingleFieldStringValue(doc, SolrConstants.ACCESSCONDITION));
        }
    }

    /**
     * @see Indexer#cleanUpDefaultField(String)
     * @verifies replace irrelevant chars with spaces correctly
     */
    @Test
    void cleanUpDefaultField_shouldReplaceIrrelevantCharsWithSpacesCorrectly() throws Exception {
        assertEquals("A B C D", Indexer.cleanUpDefaultField(" A,B;C:D,  "));
    }

    /**
     * @see Indexer#cleanUpDefaultField(String)
     * @verifies return null if field null
     */
    @Test
    void cleanUpDefaultField_shouldReturnNullIfFieldNull() throws Exception {
        assertNull(Indexer.cleanUpDefaultField(null));
    }

    /**
     * @see Indexer#generateAnnotationDocs(Map,Path,String,String,Map)
     * @verifies return empty list if dataFolder null
     */
    @Test
    void generateAnnotationDocs_shouldReturnEmptyListIfDataFolderNull() {
        List<SolrInputDocument> docs = new MetsIndexer(hotfolder).generateAnnotationDocs(Collections.emptyMap(), null, "PPN517154005", null, null);
        assertTrue(docs.isEmpty());
    }

    /**
     * @see Indexer#generateAnnotationDocs(Map,Path,String,String,Map)
     * @verifies create docs correctly
     */
    @Test
    void generateAnnotationDocs_shouldCreateDocsCorrectly() throws Exception {
        Map<Integer, SolrInputDocument> pageDocs = new HashMap<>(2);
        {
            SolrInputDocument pageDoc = new SolrInputDocument();
            pageDoc.setField(SolrConstants.IDDOC, 123);
            pageDoc.setField(SolrConstants.ORDER, 1);
            pageDoc.setField(SolrConstants.DOCSTRCT_TOP, "topstruct");
            pageDocs.put(1, pageDoc);
        }
        {
            SolrInputDocument pageDoc = new SolrInputDocument();
            pageDoc.setField(SolrConstants.IDDOC, 124);
            pageDoc.setField(SolrConstants.ORDER, 2);
            pageDoc.setField(SolrConstants.DOCSTRCT_TOP, "topstruct");
            pageDocs.put(2, pageDoc);
        }
        {
            SolrInputDocument pageDoc = new SolrInputDocument();
            pageDoc.setField(SolrConstants.IDDOC, 133);
            pageDoc.setField(SolrConstants.ORDER, 10);
            pageDoc.setField(SolrConstants.DOCSTRCT_TOP, "topstruct");
            pageDocs.put(10, pageDoc);
        }

        Path dataFolder = Paths.get("src/test/resources/WebAnnotations");
        assertTrue(Files.isDirectory(dataFolder));

        List<SolrInputDocument> docs = new MetsIndexer(hotfolder).generateAnnotationDocs(pageDocs, dataFolder, "PPN517154005", null, null);
        assertEquals(3, docs.size());
        {
            SolrInputDocument doc = docs.stream()
                    .filter(d -> d.getFieldValue(SolrConstants.MD_ANNOTATION_ID).equals("geo"))
                    .findAny()
                    .orElseThrow(() -> new IllegalStateException("No annotation with id 'geo'"));
            assertEquals(PI_KLEIUNIV, doc.getFieldValue(SolrConstants.PI_TOPSTRUCT));
            assertEquals("topstruct", doc.getFieldValue(SolrConstants.DOCSTRCT_TOP));
            assertNull(doc.getFieldValue(SolrConstants.ORDER));
            assertNull(doc.getFieldValue(SolrConstants.IDDOC_OWNER));
            assertEquals("9.967025 51.521737", doc.getFieldValue("MD_COORDS"));
            assertEquals(SolrConstants.UGC_TYPE_ADDRESS, doc.getFieldValue(SolrConstants.UGCTYPE));
            assertNotNull(doc.getFieldValue("MD_BODY"));
        }
        {
            SolrInputDocument doc = docs.stream()
                    .filter(d -> d.getFieldValue(SolrConstants.MD_ANNOTATION_ID).equals("PPN517154005_3"))
                    .findAny()
                    .orElseThrow(() -> new IllegalStateException("No annotation with id 'PPN517154005_3'"));
            assertEquals(PI_KLEIUNIV, doc.getFieldValue(SolrConstants.PI_TOPSTRUCT));
            assertEquals("topstruct", doc.getFieldValue(SolrConstants.DOCSTRCT_TOP));
            assertEquals(2, doc.getFieldValue(SolrConstants.ORDER));
            assertEquals(124, doc.getFieldValue(SolrConstants.IDDOC_OWNER));
            assertEquals("Leipzig", doc.getFieldValue("MD_TEXT"));
            assertEquals("xywh=1378,3795,486,113", doc.getFieldValue(SolrConstants.UGCCOORDS));
            assertNotNull(doc.getFieldValue("MD_BODY"));
            assertEquals(SolrConstants.UGC_TYPE_ADDRESS, doc.getFieldValue(SolrConstants.UGCTYPE));
            assertEquals(SolrConstants.UGC_TYPE_ADDRESS + " Leipzig", doc.getFieldValue(SolrConstants.UGCTERMS));
        }
        {
            SolrInputDocument doc = docs.stream()
                    .filter(d -> d.getFieldValue(SolrConstants.MD_ANNOTATION_ID).equals("normdata"))
                    .findAny()
                    .orElseThrow(() -> new IllegalStateException("No annotation with id 'normdata'"));
            assertEquals("PPN517154005", doc.getFieldValue(SolrConstants.PI_TOPSTRUCT));
            assertEquals("topstruct", doc.getFieldValue(SolrConstants.DOCSTRCT_TOP));
            assertEquals(10, doc.getFieldValue(SolrConstants.ORDER));
            assertEquals(133, doc.getFieldValue(SolrConstants.IDDOC_OWNER));
            assertNotNull(doc.getFieldValue("MD_BODY"));
            assertEquals("Spaß in AC02949962", doc.getFieldValue(SolrConstants.ACCESSCONDITION));
            assertEquals(SolrConstants.UGC_TYPE_ADDRESS, doc.getFieldValue(SolrConstants.UGCTYPE));
        }
    }

    /**
     * @see Indexer#addGroupedMetadataDocsForPage(PhysicalElement,String,ISolrWriteStrategy)
     * @verifies add grouped metadata docs from given page to writeStrategy correctly
     */
    @Test
    void addGroupedMetadataDocsForPage_shouldAddGroupedMetadataDocsFromGivenPageToWriteStrategyCorrectly() throws Exception {
        LazySolrWriteStrategy strategy = (LazySolrWriteStrategy) AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        Indexer indexer = new MetsIndexer(hotfolder);
        PhysicalElement pe = Indexer.createPhysicalElement(2, "222", "PHYS_0000");
        pe.getDoc().addField(SolrConstants.DC, "varia");
        pe.getDoc().addField(SolrConstants.ACCESSCONDITION, "restricted");

        GroupedMetadata gmd = new GroupedMetadata();
        gmd.getFields().add(new LuceneField(SolrConstants.LABEL, "MD_TECH_FOO"));
        gmd.getFields().add(new LuceneField("MD_VALUE", "800x600"));
        gmd.getFields().add(new LuceneField("MD_FOO", "bar"));
        pe.getGroupedMetadata().add(gmd);

        Assertions.assertEquals(1, indexer.addGroupedMetadataDocsForPage(pe, PI_KLEIUNIV, strategy));
        Assertions.assertEquals(1, strategy.getDocsToAdd().size());
        SolrInputDocument doc = strategy.getDocsToAdd().get(0);
        Assertions.assertNotNull(doc);
        Assertions.assertNotNull(doc.getFieldValue(SolrConstants.IDDOC));
        Assertions.assertEquals("222", doc.getFieldValue(SolrConstants.IDDOC_OWNER));
        Assertions.assertEquals(PI_KLEIUNIV, doc.getFieldValue(SolrConstants.PI_TOPSTRUCT));
        Assertions.assertEquals(DocType.METADATA.name(), doc.getFieldValue(SolrConstants.DOCTYPE));
        Assertions.assertEquals("varia", SolrSearchIndex.getSingleFieldStringValue(doc, SolrConstants.DC));
        Assertions.assertEquals("restricted", SolrSearchIndex.getSingleFieldStringValue(doc, SolrConstants.ACCESSCONDITION));
        Assertions.assertEquals("MD_TECH_FOO", doc.getFieldValue(SolrConstants.LABEL));
        Assertions.assertEquals("800x600", doc.getFieldValue("MD_VALUE"));
        Assertions.assertEquals("bar", doc.getFieldValue("MD_FOO"));
    }

    /**
     * @see Indexer#addGroupedMetadataDocs(ISolrWriteStrategy,IndexObject)
     * @verifies add docs correctly
     */
    @Test
    void addGroupedMetadataDocs_shouldAddDocsCorrectly() throws Exception {
        LazySolrWriteStrategy strategy = (LazySolrWriteStrategy) AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        GroupedMetadata gmd = new GroupedMetadata();
        gmd.setLabel("MD_GROUP");
        gmd.setMainValue("a");
        gmd.getFields().add(new LuceneField("MD_ONE", "foo"));
        gmd.getFields().add(new LuceneField("MD_TWO", "bar"));
        indexObj.getGroupedMetadataFields().add(gmd);

        indexer.addGroupedMetadataDocs(strategy, indexObj, indexObj.getGroupedMetadataFields(), indexObj.getIddoc());
        assertEquals(1, strategy.getDocsToAdd().size());
        assertEquals("foo", strategy.getDocsToAdd().get(0).getFieldValue("MD_ONE"));
        assertEquals("bar", strategy.getDocsToAdd().get(0).getFieldValue("MD_TWO"));
    }

    /**
     * @see Indexer#addGroupedMetadataDocs(ISolrWriteStrategy,IndexObject)
     * @verifies set PI_TOPSTRUCT to child docstruct metadata
     */
    @Test
    void addGroupedMetadataDocs_shouldSetPI_TOPSTRUCTToChildDocstructMetadata() throws Exception {
        LazySolrWriteStrategy strategy = (LazySolrWriteStrategy) AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        indexObj.setTopstructPI("PPN123");
        GroupedMetadata gmd = new GroupedMetadata();
        gmd.setLabel("MD_GROUP");
        gmd.setMainValue("a");
        indexObj.getGroupedMetadataFields().add(gmd);

        indexer.addGroupedMetadataDocs(strategy, indexObj, indexObj.getGroupedMetadataFields(), indexObj.getIddoc());
        assertEquals(1, strategy.getDocsToAdd().size());
        assertEquals("PPN123", strategy.getDocsToAdd().get(0).getFieldValue(SolrConstants.PI_TOPSTRUCT));
    }

    /**
     * @see Indexer#addGroupedMetadataDocs(ISolrWriteStrategy,IndexObject)
     * @verifies set DOCSTRCT_TOP
     */
    @Test
    void addGroupedMetadataDocs_shouldSetDOCSTRCT_TOP() throws Exception {
        LazySolrWriteStrategy strategy = (LazySolrWriteStrategy) AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        indexObj.addToLucene(SolrConstants.DOCSTRCT_TOP, "monograph");
        GroupedMetadata gmd = new GroupedMetadata();
        gmd.setLabel("MD_GROUP");
        gmd.setMainValue("a");
        indexObj.getGroupedMetadataFields().add(gmd);

        indexer.addGroupedMetadataDocs(strategy, indexObj, indexObj.getGroupedMetadataFields(), indexObj.getIddoc());
        assertEquals(1, strategy.getDocsToAdd().size());
        assertEquals("monograph", strategy.getDocsToAdd().get(0).getFieldValue(SolrConstants.DOCSTRCT_TOP));
    }

    /**
     * @see Indexer#addGroupedMetadataDocs(ISolrWriteStrategy,IndexObject)
     * @verifies skip fields correctly
     */
    @Test
    void addGroupedMetadataDocs_shouldSkipFieldsCorrectly() throws Exception {
        LazySolrWriteStrategy strategy = (LazySolrWriteStrategy) AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        {
            GroupedMetadata gmd = new GroupedMetadata();
            gmd.setLabel("MD_GROUP");
            gmd.setMainValue("a");
            gmd.getFields().add(new LuceneField("MD_ONE", "foo"));
            gmd.setSkip(true); // skip this group
            indexObj.getGroupedMetadataFields().add(gmd);
        }
        {
            GroupedMetadata gmd = new GroupedMetadata();
            gmd.setLabel("MD_GROUP2");
            gmd.setMainValue("a");
            gmd.getFields().add(new LuceneField("MD_TWO", "bar"));
            indexObj.getGroupedMetadataFields().add(gmd);
        }

        indexer.addGroupedMetadataDocs(strategy, indexObj, indexObj.getGroupedMetadataFields(), indexObj.getIddoc());
        assertEquals(1, strategy.getDocsToAdd().size());
        assertNull(strategy.getDocsToAdd().get(0).getFieldValue("MD_ONE"));
        assertEquals("bar", strategy.getDocsToAdd().get(0).getFieldValue("MD_TWO"));
    }

    /**
     * @see Indexer#addGroupedMetadataDocs(ISolrWriteStrategy,IndexObject)
     * @verifies add authority metadata to group metadata docs correctly
     */
    @Test
    void addGroupedMetadataDocs_shouldAddAuthorityMetadataToGroupMetadataDocsCorrectly() throws Exception {
        LazySolrWriteStrategy strategy = (LazySolrWriteStrategy) AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        GroupedMetadata gmd = new GroupedMetadata();
        gmd.setLabel("MD_GROUP");
        gmd.setMainValue("a");
        gmd.getAuthorityDataFields().add(new LuceneField("MD_ONE", "foo"));
        gmd.getAuthorityDataFields().add(new LuceneField("MD_TWO", "bar"));
        gmd.getAuthorityDataFields().add(new LuceneField("BOOL_WHAT", "true"));
        gmd.getAuthorityDataFields().add(new LuceneField(MetadataHelper.FIELD_WKT_COORDS, "1,2,3,1"));
        gmd.getAuthorityDataFields().add(new LuceneField(MetadataHelper.FIELD_HAS_WKT_COORDS, "true"));
        indexObj.getGroupedMetadataFields().add(gmd);

        indexer.addGroupedMetadataDocs(strategy, indexObj, indexObj.getGroupedMetadataFields(), indexObj.getIddoc());

        Assertions.assertFalse(gmd.isAddCoordsToDocstruct());

        // Values are not added to metadata docs
        assertEquals(1, strategy.getDocsToAdd().size());
        assertNotNull(strategy.getDocsToAdd().get(0).getFieldValue("MD_ONE"));
        assertEquals("foo", strategy.getDocsToAdd().get(0).getFieldValue("MD_ONE"));
        assertNotNull(strategy.getDocsToAdd().get(0).getFieldValue("MD_TWO"));
        assertEquals("bar", strategy.getDocsToAdd().get(0).getFieldValue("MD_TWO"));

    }

    /**
     * @see Indexer#addGroupedMetadataDocs(ISolrWriteStrategy,IndexObject)
     * @verifies add authority metadata to docstruct doc correctly except coordinates
     */
    @Test
    void addGroupedMetadataDocs_shouldAddAuthorityMetadataToDocstructDocCorrectlyExceptCoordinates() throws Exception {
        LazySolrWriteStrategy strategy = (LazySolrWriteStrategy) AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        GroupedMetadata gmd = new GroupedMetadata();
        gmd.setLabel("MD_GROUP");
        gmd.setMainValue("a");
        gmd.setAddAuthorityDataToDocstruct(true);
        gmd.getAuthorityDataFields().add(new LuceneField("MD_ONE", "foo"));
        gmd.getAuthorityDataFields().add(new LuceneField("MD_TWO", "bar"));
        gmd.getAuthorityDataFields().add(new LuceneField("BOOL_WHAT", "true"));
        gmd.getAuthorityDataFields().add(new LuceneField(MetadataHelper.FIELD_WKT_COORDS, "1,2,3,1"));
        gmd.getAuthorityDataFields().add(new LuceneField(MetadataHelper.FIELD_HAS_WKT_COORDS, "true"));
        indexObj.getGroupedMetadataFields().add(gmd);

        indexer.addGroupedMetadataDocs(strategy, indexObj, indexObj.getGroupedMetadataFields(), indexObj.getIddoc());

        Assertions.assertFalse(gmd.isAddCoordsToDocstruct());

        // Values are not added to metadata docs
        assertEquals(1, strategy.getDocsToAdd().size());
        assertNull(strategy.getDocsToAdd().get(0).getFieldValue("MD_ONE"));
        assertNull(strategy.getDocsToAdd().get(0).getFieldValue("MD_TWO"));

        // Coordinate fields are still on metadata docs
        assertNotNull(strategy.getDocsToAdd().get(0).getFieldValue(MetadataHelper.FIELD_WKT_COORDS));
        assertNotNull(strategy.getDocsToAdd().get(0).getFieldValue(MetadataHelper.FIELD_HAS_WKT_COORDS));

        // Regular authority metadata are rerouted to IndexObject
        assertNotNull(indexObj.getLuceneFieldWithName("MD_ONE"));
        assertEquals("foo", indexObj.getLuceneFieldWithName("MD_ONE").getValue());
        assertNotNull(indexObj.getLuceneFieldWithName("MD_TWO"));
        assertEquals("bar", indexObj.getLuceneFieldWithName("MD_TWO").getValue());
        assertNotNull(indexObj.getLuceneFieldWithName("BOOL_WHAT"));
        assertEquals("true", indexObj.getLuceneFieldWithName("BOOL_WHAT").getValue());

        // Except for coordinate fields
        assertNull(indexObj.getLuceneFieldWithName(MetadataHelper.FIELD_WKT_COORDS));
        assertNull(indexObj.getLuceneFieldWithName(MetadataHelper.FIELD_HAS_WKT_COORDS));
    }

    /**
     * @see Indexer#addGroupedMetadataDocs(ISolrWriteStrategy,IndexObject)
     * @verifies add coordinates to docstruct doc correctly
     */
    @Test
    void addGroupedMetadataDocs_shouldAddCoordinatesToDocstructDocCorrectly() throws Exception {
        LazySolrWriteStrategy strategy = (LazySolrWriteStrategy) AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        GroupedMetadata gmd = new GroupedMetadata();
        gmd.setLabel("MD_GROUP");
        gmd.setMainValue("a");
        gmd.setAddCoordsToDocstruct(true);
        gmd.getAuthorityDataFields().add(new LuceneField(MetadataHelper.FIELD_WKT_COORDS, "1,2,3,1"));
        gmd.getAuthorityDataFields().add(new LuceneField(MetadataHelper.FIELD_HAS_WKT_COORDS, "true"));
        indexObj.getGroupedMetadataFields().add(gmd);

        indexer.addGroupedMetadataDocs(strategy, indexObj, indexObj.getGroupedMetadataFields(), indexObj.getIddoc());

        // Coordinate fields are no longer on metadata docs
        assertNull(strategy.getDocsToAdd().get(0).getFieldValue(MetadataHelper.FIELD_WKT_COORDS));
        assertNull(strategy.getDocsToAdd().get(0).getFieldValue(MetadataHelper.FIELD_HAS_WKT_COORDS));

        // Coordinate fields are rerouted to IndexObject
        assertNotNull(indexObj.getLuceneFieldWithName(MetadataHelper.FIELD_WKT_COORDS));
        assertEquals("1,2,3,1", indexObj.getLuceneFieldWithName(MetadataHelper.FIELD_WKT_COORDS).getValue());
        assertNotNull(indexObj.getLuceneFieldWithName(MetadataHelper.FIELD_HAS_WKT_COORDS));
        assertEquals("true", indexObj.getLuceneFieldWithName(MetadataHelper.FIELD_HAS_WKT_COORDS).getValue());
    }

    /**
     * @see Indexer#addGroupedMetadataDocs(ISolrWriteStrategy,IndexObject,List)
     * @verifies recursively add child metadata
     */
    @Test
    void addGroupedMetadataDocs_shouldRecursivelyAddChildMetadata() throws Exception {
        LazySolrWriteStrategy strategy = (LazySolrWriteStrategy) AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        GroupedMetadata gmd = new GroupedMetadata();
        gmd.setLabel("MD_GROUP");
        gmd.setMainValue("a");
        gmd.getFields().add(new LuceneField("MD_ONE", "foo"));
        gmd.getFields().add(new LuceneField("MD_TWO", "bar"));
        indexObj.getGroupedMetadataFields().add(gmd);

        GroupedMetadata gmdChild = new GroupedMetadata();
        gmdChild.setLabel("MD_GROUP");
        gmdChild.setMainValue("a");
        gmdChild.getFields().add(new LuceneField("MD_ONE", "foo"));
        gmdChild.getFields().add(new LuceneField("MD_TWO", "bar"));
        gmd.getChildren().add(gmdChild);

        GroupedMetadata gmdGrandchild = new GroupedMetadata();
        gmdGrandchild.setLabel("MD_GROUP");
        gmdGrandchild.setMainValue("a");
        gmdGrandchild.getFields().add(new LuceneField("MD_ONE", "foo"));
        gmdGrandchild.getFields().add(new LuceneField("MD_TWO", "bar"));
        gmdChild.getChildren().add(gmdGrandchild);

        indexer.addGroupedMetadataDocs(strategy, indexObj, indexObj.getGroupedMetadataFields(), indexObj.getIddoc());
        assertEquals(3, strategy.getDocsToAdd().size());

        String iddocParent = (String) strategy.getDocsToAdd().get(0).getFieldValue(SolrConstants.IDDOC);
        assertNotNull(iddocParent);
        assertEquals("foo", strategy.getDocsToAdd().get(0).getFieldValue("MD_ONE"));
        assertEquals("bar", strategy.getDocsToAdd().get(0).getFieldValue("MD_TWO"));

        String iddocChild = (String) strategy.getDocsToAdd().get(1).getFieldValue(SolrConstants.IDDOC);
        assertNotNull(iddocChild);
        assertEquals(iddocParent, strategy.getDocsToAdd().get(1).getFieldValue(SolrConstants.IDDOC_OWNER));
        assertEquals("foo", strategy.getDocsToAdd().get(1).getFieldValue("MD_ONE"));
        assertEquals("bar", strategy.getDocsToAdd().get(1).getFieldValue("MD_TWO"));

        String iddocGrandchild = (String) strategy.getDocsToAdd().get(2).getFieldValue(SolrConstants.IDDOC);
        assertNotNull(iddocGrandchild);
        assertEquals(iddocChild, strategy.getDocsToAdd().get(2).getFieldValue(SolrConstants.IDDOC_OWNER));
        assertEquals("foo", strategy.getDocsToAdd().get(2).getFieldValue("MD_ONE"));
        assertEquals("bar", strategy.getDocsToAdd().get(2).getFieldValue("MD_TWO"));
    }

    /**
     * @see Indexer#generateUserGeneratedContentDocsForPage(SolrInputDocument,Path,String,String,Map,int,String)
     * @verifies return empty list if dataFolder null
     */
    @Test
    void generateUserGeneratedContentDocsForPage_shouldReturnEmptyListIfDataFolderNull() throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        List<SolrInputDocument> result =
                indexer.generateUserGeneratedContentDocsForPage(new SolrInputDocument("foo", "bar"), null, "foo", null, Collections.emptyMap(), 1,
                        "foo");
        assertTrue(result.isEmpty());
    }

    /**
     * @see Indexer#generateUserGeneratedContentDocForPage(Element,SolrInputDocument,String,String,Map,int)
     * @verifies throw IllegalArgumentException if eleContent null
     */
    @Test
    void generateUserGeneratedContentDocForPage_shouldThrowIllegalArgumentExceptionIfEleContentNull() throws Exception {
        MetsIndexer metsIndeer = new MetsIndexer(hotfolder);
        Map<String, String> groupIds = Collections.emptyMap();

        Assertions.assertThrows(IllegalArgumentException.class,
                () -> metsIndeer.generateUserGeneratedContentDocForPage(null, null, "foo", null, groupIds, 1));
    }

    /**
     * @see Indexer#generateUserCommentDocsForPage(SolrInputDocument,Path,String,String,Map,int)
     * @verifies return empty list if dataFolder null
     */
    @Test
    void generateUserCommentDocsForPage_shouldReturnEmptyListIfDataFolderNull() throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        List<SolrInputDocument> result =
                indexer.generateUserCommentDocsForPage(new SolrInputDocument("foo", "bar"), null, "foo", null, Collections.emptyMap(), 1);
        assertTrue(result.isEmpty());
    }

    /**
     * @see Indexer#generateUserCommentDocsForPage(SolrInputDocument,Path,String,String,Map,int,String)
     * @verifies construct doc correctly
     */
    @Test
    void generateUserCommentDocsForPage_shouldConstructDocCorrectly() throws Exception {
        Path dataFolder = Paths.get("src/test/resources/ugc");
        assertTrue(Files.isDirectory(dataFolder));

        DocUpdateIndexer indexer = new DocUpdateIndexer(hotfolder);

        String docstrct = "monograph";
        SolrInputDocument ownerDoc = new SolrInputDocument();
        ownerDoc.setField(SolrConstants.IDDOC_OWNER, 123L);
        ownerDoc.setField(SolrConstants.DOCSTRCT_TOP, docstrct);
        List<SolrInputDocument> docs =
                indexer.generateUserCommentDocsForPage(ownerDoc, dataFolder, "PPN123", "PPN-anchor", null, 1);
        assertNotNull(docs);
        assertEquals(2, docs.size());

        // Cannot guarantee reading order from file system, so check for either/or values
        for (SolrInputDocument doc : docs) {
            assertEquals(1, doc.getFieldValue(SolrConstants.ORDER));
            assertEquals(123L, doc.getFieldValue(SolrConstants.IDDOC_OWNER));
            assertEquals(docstrct, doc.getFieldValue(SolrConstants.DOCSTRCT_TOP));
            assertTrue("a comment".equals(doc.getFieldValue("MD_TEXT")) || "another comment".equals(doc.getFieldValue("MD_TEXT")));
            assertTrue("COMMENT  a comment".equals(doc.getFieldValue(SolrConstants.UGCTERMS))
                    || "COMMENT  another comment".equals(doc.getFieldValue(SolrConstants.UGCTERMS)));
            assertTrue("http://localhost:8080/viewer/api/v1/annotations/comment_13/".equals(doc.getFieldValue("MD_ANNOTATION_ID"))
                    || "http://localhost:8080/viewer/api/v1/annotations/comment_14/".equals(doc.getFieldValue("MD_ANNOTATION_ID")));
        }
    }

    /**
     * @see Indexer#generateUserCommentDocsForPage(SolrInputDocument,Path,String,String,Map,int,String)
     * @verifies skip comments for other pages
     */
    @Test
    void generateUserCommentDocsForPage_shouldSkipCommentsForOtherPages() throws Exception {
        Path dataFolder = Paths.get("src/test/resources/ugc");
        assertTrue(Files.isDirectory(dataFolder));

        DocUpdateIndexer indexer = new DocUpdateIndexer(hotfolder);

        String docstrct = "monograph";
        SolrInputDocument ownerDoc = new SolrInputDocument();
        ownerDoc.setField(SolrConstants.IDDOC_OWNER, 123L);
        ownerDoc.setField(SolrConstants.DOCSTRCT_TOP, docstrct);
        List<SolrInputDocument> docs =
                indexer.generateUserCommentDocsForPage(ownerDoc, dataFolder, "PPN123", "PPN-anchor", null, 2);
        assertNotNull(docs);
        assertEquals(0, docs.size());
    }

    /**
     * @see Indexer#parseMimeType(SolrInputDocument,String)
     * @verifies parse mime type from mp4 file correctly
     */
    @Test
    void parseMimeType_shouldParseMimeTypeFromMp4FileCorrectly() throws Exception {
        SolrInputDocument doc = new SolrInputDocument();
        Indexer.parseMimeType(doc, "src/text/resouces/LIDO/1292624_media/Film77.mp4");

        assertEquals("video/mp4", doc.getFieldValue(SolrConstants.MIMETYPE));
        assertEquals("Film77.mp4", doc.getFieldValue(SolrConstants.FILENAME + "_MP4"));
    }

    /**
     * @see Indexer#addGroupedMetadataDocs(GroupedMetadata,ISolrWriteStrategy,IndexObject,long,Set,List)
     * @verifies throw IllegalArgumentException if gmd null
     */
    @Test
    void addGroupedMetadataDocs_shouldThrowIllegalArgumentExceptionIfGmdNull() throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        ISolrWriteStrategy strategy = AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        Set<String> skipFields = new HashSet<>();
        List<LuceneField> dcFields = Collections.emptyList();
        String iddoc = UUID.randomUUID().toString();

        Assertions.assertThrows(IllegalArgumentException.class,
                () -> indexer.addGroupedMetadataDocs(null, strategy, indexObj, iddoc, skipFields, dcFields));
    }

    /**
     * @see Indexer#addGroupedMetadataDocs(GroupedMetadata,ISolrWriteStrategy,IndexObject,long,Set,List)
     * @verifies throw IllegalArgumentException indexObj null
     */
    @Test
    void addGroupedMetadataDocs_shouldThrowIllegalArgumentExceptionIndexObjNull() throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        GroupedMetadata gmd = new GroupedMetadata();
        ISolrWriteStrategy strategy = AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        Set<String> skipFields = new HashSet<>();
        List<LuceneField> dcFields = Collections.emptyList();
        String iddoc = UUID.randomUUID().toString();

        Assertions.assertThrows(IllegalArgumentException.class,
                () -> indexer.addGroupedMetadataDocs(gmd, strategy, null, iddoc, skipFields, dcFields));
    }

    /**
     * @see Indexer#addGroupedMetadataDocs(GroupedMetadata,ISolrWriteStrategy,IndexObject,long,Set,List)
     * @verifies throw IllegalArgumentException if writeStrategy null
     */
    @Test
    void addGroupedMetadataDocs_shouldThrowIllegalArgumentExceptionIfWriteStrategyNull() throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        GroupedMetadata gmd = new GroupedMetadata();
        Set<String> skipFields = new HashSet<>();
        List<LuceneField> dcFields = Collections.emptyList();
        String iddoc = UUID.randomUUID().toString();

        Assertions.assertThrows(IllegalArgumentException.class,
                () -> indexer.addGroupedMetadataDocs(gmd, null, indexObj, iddoc, skipFields, dcFields));
    }

    /**
     * @see Indexer#addGroupedMetadataDocs(GroupedMetadata,ISolrWriteStrategy,IndexObject,long,Set,List)
     * @verifies add BOOL_WKT_COORDINATES true to docstruct if WKT_COORDS found
     */
    @Test
    void addGroupedMetadataDocs_shouldAddBOOL_WKT_COORDINATESTrueToDocstructIfWKT_COORDSFound() throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        indexer.setDataRepository(new DataRepository("src/test/resources", true));

        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        GroupedMetadata gmd = new GroupedMetadata();
        gmd.setMainValue("foo");
        gmd.setAddCoordsToDocstruct(true);
        gmd.getAuthorityDataFields().add(new LuceneField(MetadataHelper.FIELD_WKT_COORDS, "1.0, 2.0, 3.0, 4.0"));
        gmd.getAuthorityDataFields().add(new LuceneField(MetadataHelper.FIELD_HAS_WKT_COORDS, "false"));
        indexer.addGroupedMetadataDocs(gmd, AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder), indexObj, UUID.randomUUID().toString(),
                new HashSet<>(), Collections.emptyList());
        assertEquals(2, indexObj.getLuceneFields().size());
        assertEquals(MetadataHelper.FIELD_HAS_WKT_COORDS, indexObj.getLuceneFields().get(0).getField());
        assertEquals("true", indexObj.getLuceneFields().get(0).getValue());
    }

    /**
     * @see Indexer#checkOldDataFolder(Map,String,String)
     * @verifies throw IllegalArgumentException if dataFolders null
     */
    @Test
    void checkOldDataFolder_shouldThrowIllegalArgumentExceptionIfDataFoldersNull() throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        Assertions.assertThrows(IllegalArgumentException.class, () -> indexer.checkOldDataFolder(null, DataRepository.PARAM_ALTO, "foo"));
    }

    /**
     * @see Indexer#checkOldDataFolder(Map,String,String)
     * @verifies throw IllegalArgumentException if paramName null
     */
    @Test
    void checkOldDataFolder_shouldThrowIllegalArgumentExceptionIfParamNameNull() throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        Map<String, Path> dataFolders = Collections.emptyMap();

        Assertions.assertThrows(IllegalArgumentException.class, () -> indexer.checkOldDataFolder(dataFolders, null, "foo"));
    }

    /**
     * @see Indexer#checkOldDataFolder(Map,String,String)
     * @verifies throw IllegalArgumentException if pi null
     */
    @Test
    void checkOldDataFolder_shouldThrowIllegalArgumentExceptionIfPiNull() throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        Map<String, Path> dataFolders = Collections.emptyMap();

        Assertions.assertThrows(IllegalArgumentException.class, () -> indexer.checkOldDataFolder(dataFolders, DataRepository.PARAM_ALTO, null));
    }

    /**
     * @see Indexer#checkDataFolders(String)
     * @verifies add data folder paths correctly
     */
    @Test
    void checkDataFolders_shouldAddDataFolderPathsCorrectly() throws Exception {
        String fileNameRoot = "foo";
        assertTrue(Files
                .isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + Indexer.FOLDER_SUFFIX_MEDIA))));
        assertTrue(Files.isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + "_txt"))));
        assertTrue(
                Files.isDirectory(
                        Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + Indexer.FOLDER_SUFFIX_TXTCROWD))));
        assertTrue(Files.isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + "_wc"))));
        assertTrue(Files.isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + "_alto"))));
        assertTrue(
                Files.isDirectory(
                        Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + Indexer.FOLDER_SUFFIX_ALTOCROWD))));
        assertTrue(Files.isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + "_xml"))));
        assertTrue(Files.isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + "_pdf"))));
        assertTrue(Files.isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + "_mix"))));
        assertTrue(Files.isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + "_src"))));
        assertTrue(Files.isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + "_ugc"))));
        assertTrue(Files.isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + "_cms"))));
        assertTrue(Files.isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + "_tei"))));
        assertTrue(
                Files.isDirectory(Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + "_annotations"))));
        assertTrue(
                Files.isDirectory(Files
                        .createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + Indexer.FOLDER_SUFFIX_DOWNLOADIMAGES))));
        assertTrue(Files.isDirectory(
                Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + Indexer.FOLDER_SUFFIX_TRANSCRIPT))));
        assertTrue(Files.isDirectory(
                Files.createDirectory(Paths.get(hotfolder.getHotfolderPath().toString(), fileNameRoot + Indexer.FOLDER_SUFFIX_VTT))));

        Map<String, Path> result = Indexer.checkDataFolders(hotfolder.getHotfolderPath(), fileNameRoot);
        assertNotNull(result);
        assertNotNull(result.get(DataRepository.PARAM_MEDIA));
        assertNotNull(result.get(DataRepository.PARAM_FULLTEXT));
        assertNotNull(result.get(DataRepository.PARAM_FULLTEXTCROWD));
        assertNotNull(result.get(DataRepository.PARAM_TEIWC));
        assertNotNull(result.get(DataRepository.PARAM_ALTO));
        assertNotNull(result.get(DataRepository.PARAM_ALTOCROWD));
        assertNotNull(result.get(DataRepository.PARAM_ABBYY));
        assertNotNull(result.get(DataRepository.PARAM_PAGEPDF));
        assertNotNull(result.get(DataRepository.PARAM_MIX));
        assertNotNull(result.get(DataRepository.PARAM_SOURCE));
        assertNotNull(result.get(DataRepository.PARAM_UGC));
        assertNotNull(result.get(DataRepository.PARAM_CMS));
        assertNotNull(result.get(DataRepository.PARAM_TEIMETADATA));
        assertNotNull(result.get(DataRepository.PARAM_ANNOTATIONS));
        assertNotNull(result.get(DataRepository.PARAM_DOWNLOAD_IMAGES_TRIGGER));
        assertEquals(hotfolder.getHotfolderPath().resolve(fileNameRoot + Indexer.FOLDER_SUFFIX_TRANSCRIPT),
                result.get(DataRepository.PARAM_TRANSCRIPT));
        assertEquals(hotfolder.getHotfolderPath().resolve(fileNameRoot + Indexer.FOLDER_SUFFIX_VTT), result.get(DataRepository.PARAM_VTT));
    }

    /**
     * @see Indexer#checkDataFolders(Path,String)
     * @verifies prefer ner alto folder over alto folder
     */
    @Test
    void checkDataFolders_shouldPreferNerAltoFolderOverAltoFolder() throws Exception {
        String fileNameRoot = "bar";
        Files.createDirectory(hotfolder.getHotfolderPath().resolve(fileNameRoot + "_alto"));
        Path nerAltoFolder = Files.createDirectory(hotfolder.getHotfolderPath().resolve(fileNameRoot + "_neralto"));

        Map<String, Path> result = Indexer.checkDataFolders(hotfolder.getHotfolderPath(), fileNameRoot);
        assertEquals(nerAltoFolder, result.get(DataRepository.PARAM_ALTO));
    }

    /**
     * @see Indexer#checkReindexSettings(Map,Map)
     * @verifies throw IllegalArgumentException if dataFolders null
     */
    @Test
    void checkReindexSettings_shouldThrowIllegalArgumentExceptionIfDataFoldersNull() throws Exception {
        Map<String, Boolean> reindexSettings = Collections.emptyMap();
        Assertions.assertThrows(IllegalArgumentException.class, () -> Indexer.checkReindexSettings(null, reindexSettings));
    }

    /**
     * @see Indexer#checkReindexSettings(Map,Map)
     * @verifies throw IllegalArgumentException if reindexSettings null
     */
    @Test
    void checkReindexSettings_shouldThrowIllegalArgumentExceptionIfReindexSettingsNull() throws Exception {
        Map<String, Path> dataFolders = Collections.emptyMap();
        Assertions.assertThrows(IllegalArgumentException.class, () -> Indexer.checkReindexSettings(dataFolders, null));
    }

    /**
     * @see Indexer#checkReindexSettings(Map,Map)
     * @verifies add reindex flags correctly if data folders missing
     */
    @Test
    void checkReindexSettings_shouldAddReindexFlagsCorrectlyIfDataFoldersMissing() throws Exception {
        Map<String, Boolean> reindexSettings = new HashMap<>();

        Indexer.checkReindexSettings(Collections.emptyMap(), reindexSettings);
        assertTrue(reindexSettings.get(DataRepository.PARAM_MEDIA));
        assertTrue(reindexSettings.get(DataRepository.PARAM_TRANSCRIPT));
        assertTrue(reindexSettings.get(DataRepository.PARAM_VTT));
        assertTrue(reindexSettings.get(DataRepository.PARAM_FULLTEXT));
        assertTrue(reindexSettings.get(DataRepository.PARAM_FULLTEXTCROWD));
        assertTrue(reindexSettings.get(DataRepository.PARAM_TEIWC));
        assertTrue(reindexSettings.get(DataRepository.PARAM_ALTO));
        assertTrue(reindexSettings.get(DataRepository.PARAM_ALTOCROWD));
        assertTrue(reindexSettings.get(DataRepository.PARAM_ABBYY));
        assertTrue(reindexSettings.get(DataRepository.PARAM_MIX));
        assertTrue(reindexSettings.get(DataRepository.PARAM_UGC));
        assertTrue(reindexSettings.get(DataRepository.PARAM_CMS));
        assertTrue(reindexSettings.get(DataRepository.PARAM_TEIMETADATA));
        assertTrue(reindexSettings.get(DataRepository.PARAM_ANNOTATIONS));
    }

    /**
     * @see Indexer#checkReindexSettings(Map,Map)
     * @verifies not add reindex flags if data folders present
     */
    @Test
    void checkReindexSettings_shouldNotAddReindexFlagsIfDataFoldersPresent() throws Exception {
        Map<String, Boolean> reindexSettings = new HashMap<>();

        Map<String, Path> dataFolders = new HashMap<>();
        Path p = Paths.get("foo");
        dataFolders.put(DataRepository.PARAM_MEDIA, p);
        dataFolders.put(DataRepository.PARAM_FULLTEXT, p);
        dataFolders.put(DataRepository.PARAM_FULLTEXTCROWD, p);
        dataFolders.put(DataRepository.PARAM_TEIWC, p);
        dataFolders.put(DataRepository.PARAM_ALTO, p);
        dataFolders.put(DataRepository.PARAM_ALTOCROWD, p);
        dataFolders.put(DataRepository.PARAM_ABBYY, p);
        dataFolders.put(DataRepository.PARAM_MIX, p);
        dataFolders.put(DataRepository.PARAM_UGC, p);
        dataFolders.put(DataRepository.PARAM_CMS, p);
        dataFolders.put(DataRepository.PARAM_TEIMETADATA, p);
        dataFolders.put(DataRepository.PARAM_ANNOTATIONS, p);
        dataFolders.put(DataRepository.PARAM_TRANSCRIPT, p);
        dataFolders.put(DataRepository.PARAM_VTT, p);

        Indexer.checkReindexSettings(dataFolders, reindexSettings);
        assertNull(reindexSettings.get(DataRepository.PARAM_MEDIA));
        assertNull(reindexSettings.get(DataRepository.PARAM_TRANSCRIPT));
        assertNull(reindexSettings.get(DataRepository.PARAM_VTT));
        assertNull(reindexSettings.get(DataRepository.PARAM_FULLTEXT));
        assertNull(reindexSettings.get(DataRepository.PARAM_FULLTEXTCROWD));
        assertNull(reindexSettings.get(DataRepository.PARAM_TEIWC));
        assertNull(reindexSettings.get(DataRepository.PARAM_ALTO));
        assertNull(reindexSettings.get(DataRepository.PARAM_ALTOCROWD));
        assertNull(reindexSettings.get(DataRepository.PARAM_ABBYY));
        assertNull(reindexSettings.get(DataRepository.PARAM_MIX));
        assertNull(reindexSettings.get(DataRepository.PARAM_UGC));
        assertNull(reindexSettings.get(DataRepository.PARAM_CMS));
        assertNull(reindexSettings.get(DataRepository.PARAM_TEIMETADATA));
        assertNull(reindexSettings.get(DataRepository.PARAM_ANNOTATIONS));
    }

    /**
     * @see Indexer#checkReindexSettings(Map,Map)
     * @verifies return alt value correctly
     */
    @Test
    void checkThumbnailFileName_shouldReturnAltValueCorrectly() throws Exception {
        SolrInputDocument doc = new SolrInputDocument();
        doc.setField("FILENAME_JPEG", "001.jpg");
        assertEquals("001.jpg", Indexer.checkThumbnailFileName("001.ogg", doc));

        doc.setField("FILENAME_TIFF", "001.tif");
        assertEquals("001.tif", Indexer.checkThumbnailFileName("001.ogg", doc));
    }

    /**
     * @see Indexer#checkReindexSettings(Map,Map)
     * @verifies return png alt value if no other alternative available
     */
    @Test
    void checkThumbnailFileName_shouldReturnPngAltValueIfNoOtherAlternativeAvailable() throws Exception {
        SolrInputDocument doc = new SolrInputDocument();
        doc.setField("FILENAME_PNG", "001.png");
        assertEquals("001.png", Indexer.checkThumbnailFileName("001.ogg", doc));
    }

    /**
     * @see Indexer#checkReindexSettings(Map,Map)
     * @verifies return fileName if image
     */
    @Test
    void checkThumbnailFileName_shouldReturnFileNameIfImage() throws Exception {
        SolrInputDocument doc = new SolrInputDocument();
        doc.setField("FILENAME_JPEG", "001.jpg");
        assertEquals("001.png", Indexer.checkThumbnailFileName("001.png", doc));
    }

    /**
     * @see Indexer#checkReindexSettings(Map,Map)
     * @verifies return fileName if url
     */
    @Test
    void checkThumbnailFileName_shouldReturnFileNameIfUrl() throws Exception {
        SolrInputDocument doc = new SolrInputDocument();
        doc.setField("FILENAME_JPEG", "001.jpg");
        assertEquals("https://foo.bar/iiif/12345/info.json", Indexer.checkThumbnailFileName("https://foo.bar/iiif/12345/info.json", doc));
    }

    /**
     * @throws IOException
     * @see Indexer#addGroupDocs(IndexObject,ISolrWriteStrategy)
     * @verifies add group id as anchor pi to certain docstructs
     */
    @Test
    void addGroupDocs_shouldAddGroupIdAsAnchorPiToCertainDocstructs() throws IOException {
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        indexObj.getGroupIds().put(SolrConstants.PREFIX_GROUPID + "NEWSPAPER", "ID123");

        ISolrWriteStrategy strategy = AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        assertEquals(LazySolrWriteStrategy.class, strategy.getClass());

        indexer.addGroupDocs(indexObj, strategy);
        assertEquals("ID123", indexObj.getAnchorPI());
        assertEquals(1, ((LazySolrWriteStrategy) strategy).getDocsToAdd().size());
    }

    /**
     * @throws IOException
     * @see Indexer#addGroupDocs(IndexObject,ISolrWriteStrategy)
     * @verifies not add group doc if group id equals anchor pi
     */
    @Test
    void addGroupDocs_shouldNotAddGroupDocIfGroupIdEqualsAnchorPi() throws IOException {
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        indexObj.setAnchorPI("ID123");
        indexObj.getGroupIds().put(SolrConstants.PREFIX_GROUPID + "NEWSPAPER", "ID123");

        ISolrWriteStrategy strategy = AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        assertEquals(LazySolrWriteStrategy.class, strategy.getClass());

        indexer.addGroupDocs(indexObj, strategy);
        assertEquals("ID123", indexObj.getAnchorPI());
        assertEquals(0, ((LazySolrWriteStrategy) strategy).getDocsToAdd().size());
    }

    /**
     * @throws IOException
     * @see Indexer#addGroupDocs(IndexObject,ISolrWriteStrategy)
     * @verifies add thumbnail field to group doc
     */
    @Test
    void addGroupDocs_shouldAddThumbnailFieldToGroupDoc() throws IOException {
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        indexObj.getGroupIds().put(SolrConstants.PREFIX_GROUPID + "PODCAST", "PODCAST123");
        indexObj.addToLucene("MD_TITLE_PODCAST", "Podcast title");
        indexObj.addToLucene("THUMBNAIL_PODCAST", "https://example.com/podcast.jpg");

        ISolrWriteStrategy strategy = AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        assertEquals(LazySolrWriteStrategy.class, strategy.getClass());

        indexer.addGroupDocs(indexObj, strategy);
        List<SolrInputDocument> docs = ((LazySolrWriteStrategy) strategy).getDocsToAdd();
        assertEquals(1, docs.size());
        assertEquals("PODCAST123", docs.get(0).getFieldValue(SolrConstants.PI));
        assertEquals("Podcast title", docs.get(0).getFieldValue(SolrConstants.LABEL));
        assertEquals("https://example.com/podcast.jpg", docs.get(0).getFieldValue(SolrConstants.THUMBNAIL));
    }

    /**
     * @throws IOException
     * @see Indexer#addGroupDocs(IndexObject,ISolrWriteStrategy)
     * @verifies remove group thumbnail field from index object
     */
    @Test
    void addGroupDocs_shouldRemoveGroupThumbnailFieldFromIndexObject() throws IOException {
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        indexObj.getGroupIds().put(SolrConstants.PREFIX_GROUPID + "PODCAST", "PODCAST123");
        indexObj.addToLucene(SolrConstants.THUMBNAIL, "episode.jpg");
        indexObj.addToLucene("MD_TITLE_PODCAST", "Podcast title");
        indexObj.addToLucene("THUMBNAIL_PODCAST", "https://example.com/podcast.jpg");

        ISolrWriteStrategy strategy = AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        indexer.addGroupDocs(indexObj, strategy);
        assertNull(indexObj.getLuceneFieldWithName("THUMBNAIL_PODCAST"));
        assertNotNull(indexObj.getLuceneFieldWithName("MD_TITLE_PODCAST"));
        assertNotNull(indexObj.getLuceneFieldWithName(SolrConstants.THUMBNAIL));
        assertEquals("episode.jpg", indexObj.getLuceneFieldWithName(SolrConstants.THUMBNAIL).getValue());
    }

    /**
     * @see Indexer#addGroupDocs(IndexObject,ISolrWriteStrategy)
     * @verifies mark existing group docs with different iddoc for deletion
     */
    @Test
    void addGroupDocs_shouldMarkExistingGroupDocsWithDifferentIddocForDeletion() throws Exception {
        // Group doc with a random IDDOC, as created by older versions
        String oldIddoc = UUID.randomUUID().toString();
        SolrInputDocument oldDoc = new SolrInputDocument();
        oldDoc.setField(SolrConstants.IDDOC, oldIddoc);
        oldDoc.setField(SolrConstants.DOCTYPE, SolrConstants.DocType.GROUP.name());
        oldDoc.setField(SolrConstants.PI, "ID123");
        oldDoc.setField(SolrConstants.PI_TOPSTRUCT, "ID123");
        oldDoc.setField(SolrConstants.DATECREATED, 1000L);
        SolrSearchIndex searchIndex = SolrIndexerDaemon.getInstance().getSearchIndex();
        searchIndex.writeToIndex(oldDoc);
        searchIndex.commit(false);

        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        indexObj.getGroupIds().put(SolrConstants.PREFIX_GROUPID + "SERIES", "ID123");
        ISolrWriteStrategy strategy = AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        indexer.addGroupDocs(indexObj, strategy);

        List<SolrInputDocument> docsToAdd = ((LazySolrWriteStrategy) strategy).getDocsToAdd();
        assertEquals(1, docsToAdd.size());
        assertEquals(SolrSearchIndex.getGroupDocIddoc("ID123"), docsToAdd.get(0).getFieldValue(SolrConstants.IDDOC));
        assertEquals(Collections.singleton(oldIddoc), indexer.iddocsToDelete);
    }

    /**
     * @see Indexer#addGroupDocs(IndexObject,ISolrWriteStrategy)
     * @verifies add all values of multi valued fields to group doc
     */
    @Test
    void addGroupDocs_shouldAddAllValuesOfMultiValuedFieldsToGroupDoc() throws IOException {
        Indexer indexer = new MetsIndexer(hotfolder);
        IndexObject indexObj = new IndexObject(UUID.randomUUID().toString());
        indexObj.getGroupIds().put(SolrConstants.PREFIX_GROUPID + "PODCAST", "PODCAST123");
        indexObj.addToLucene("MD_TITLE_PODCAST", "Podcast title");
        indexObj.addToLucene("MD_SUBJECT_PODCAST", "Arts");
        indexObj.addToLucene("MD_SUBJECT_PODCAST", "Books");
        indexObj.addToLucene("MD_SUBJECT_PODCAST", "Arts");

        ISolrWriteStrategy strategy = AbstractWriteStrategy.create(null, new HashMap<>(), hotfolder);
        indexer.addGroupDocs(indexObj, strategy);
        List<SolrInputDocument> docs = ((LazySolrWriteStrategy) strategy).getDocsToAdd();
        assertEquals(1, docs.size());
        assertEquals(List.of("Arts", "Books"), new ArrayList<>(docs.get(0).getFieldValues("MD_SUBJECT")));
        assertEquals("Podcast title", docs.get(0).getFieldValue(SolrConstants.LABEL));
        assertEquals("podcast", docs.get(0).getFieldValue(SolrConstants.DOCSTRCT));
    }

    /**
     * @see Indexer#isPrerenderPagePdfsRequired(String)
     * @verifies return true if record media folder not empty
     */
    @Test
    void isPrerenderPagePdfsRequired_shouldReturnTrueIfRecordMediaFolderNotEmpty(@TempDir Path tempDir) throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        DataRepository dataRepository = new DataRepository(tempDir.toString(), true);
        indexer.setDataRepository(dataRepository);
        Path recordMediaFolder = Files.createDirectory(dataRepository.getDir(DataRepository.PARAM_MEDIA).resolve("PPN123"));
        Files.writeString(recordMediaFolder.resolve("00000001.jpg"), "image");

        SolrIndexerDaemon.getInstance().getConfiguration().overrideValue("init.viewerNotifications.prerenderPdfs[@enabled]", true);
        try {
            Assertions.assertTrue(indexer.isPrerenderPagePdfsRequired("PPN123"));
        } finally {
            SolrIndexerDaemon.getInstance().getConfiguration().overrideValue("init.viewerNotifications.prerenderPdfs[@enabled]", false);
        }
    }

    /**
     * @see Indexer#isPrerenderPagePdfsRequired(String)
     * @verifies return false if record media folder missing or empty
     */
    @Test
    void isPrerenderPagePdfsRequired_shouldReturnFalseIfRecordMediaFolderMissingOrEmpty(@TempDir Path tempDir) throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        DataRepository dataRepository = new DataRepository(tempDir.toString(), true);
        indexer.setDataRepository(dataRepository);
        // Media files of another record must not trigger prerendering for this one
        Path otherMediaFolder = Files.createDirectory(dataRepository.getDir(DataRepository.PARAM_MEDIA).resolve("PPN456"));
        Files.writeString(otherMediaFolder.resolve("00000001.jpg"), "image");

        SolrIndexerDaemon.getInstance().getConfiguration().overrideValue("init.viewerNotifications.prerenderPdfs[@enabled]", true);
        try {
            Assertions.assertFalse(indexer.isPrerenderPagePdfsRequired("PPN123"));
            Files.createDirectory(dataRepository.getDir(DataRepository.PARAM_MEDIA).resolve("PPN123"));
            Assertions.assertFalse(indexer.isPrerenderPagePdfsRequired("PPN123"));
        } finally {
            SolrIndexerDaemon.getInstance().getConfiguration().overrideValue("init.viewerNotifications.prerenderPdfs[@enabled]", false);
        }
    }

    /**
     * @see Indexer#isPrerenderPagePdfsRequired(String)
     * @verifies return false if prerendering disabled
     */
    @Test
    void isPrerenderPagePdfsRequired_shouldReturnFalseIfPrerenderingDisabled(@TempDir Path tempDir) throws Exception {
        Indexer indexer = new MetsIndexer(hotfolder);
        DataRepository dataRepository = new DataRepository(tempDir.toString(), true);
        indexer.setDataRepository(dataRepository);
        Path recordMediaFolder = Files.createDirectory(dataRepository.getDir(DataRepository.PARAM_MEDIA).resolve("PPN123"));
        Files.writeString(recordMediaFolder.resolve("00000001.jpg"), "image");

        Assertions.assertFalse(SolrIndexerDaemon.getInstance().getConfiguration().isPrerenderPdfsEnabled());
        Assertions.assertFalse(indexer.isPrerenderPagePdfsRequired("PPN123"));
    }
}
