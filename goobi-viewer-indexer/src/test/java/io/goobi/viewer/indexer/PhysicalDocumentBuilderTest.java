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

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;

import org.jdom2.Element;
import org.jdom2.Namespace;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.goobi.viewer.indexer.helper.JDomXP;
import io.goobi.viewer.indexer.model.PhysicalElement;
import io.goobi.viewer.indexer.model.SolrConstants;
import io.goobi.viewer.indexer.model.SolrConstants.DocType;

class PhysicalDocumentBuilderTest extends AbstractSolrEnabledTest {

    /** Logger for this class. */
    //    private static final Logger logger = LogManager.getLogger(PhysicalDocumentBuilderTest.class);

    /**
     * @see MetsIndexer#buildPagesXpathExpresson()
     * @verifies build expression correctly
     */
    @Test
    void buildPagesXpathExpresson_shouldBuildExpressionCorrectly() {
        assertEquals(
                "/mets:mets/mets:structMap[@TYPE=\"PHYSICAL\"]/mets:div/mets:div"
                        + "[@TYPE=\"page\" or @TYPE=\"object\" or @TYPE=\"audio\" or @TYPE=\"video\"]",
                PhysicalDocumentBuilder.buildPagesXpathExpresson());
    }

    @Test
    void index_shouldFindDownloadResourceFilegroup() throws Exception {
        Path metPath = Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_download_resources.xml").toAbsolutePath();
        JDomXP xp = new JDomXP(JDomXP.readXmlFile(metPath.toAbsolutePath().toString()));
        PhysicalDocumentBuilder builder = new PhysicalDocumentBuilder(List.of("DOWNLOAD_RESOURCE"), Collections.emptyList(), Collections.emptyMap(),
                xp, null, null, DocType.DOWNLOAD_RESOURCE);
        Assertions.assertTrue(builder.isFileGroupExists());
    }

    @Test
    void index_shouldFindNoDownloadResourceFilegroup() throws Exception {
        Path metPath = Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005.xml").toAbsolutePath();
        JDomXP xp = new JDomXP(JDomXP.readXmlFile(metPath.toAbsolutePath().toString()));
        PhysicalDocumentBuilder builder = new PhysicalDocumentBuilder(List.of("DOWNLOAD_RESOURCE"), Collections.emptyList(), Collections.emptyMap(),
                xp, null, null, DocType.DOWNLOAD_RESOURCE);
        Assertions.assertFalse(builder.isFileGroupExists());
    }

    /**
     * @see PhysicalDocumentBuilder#getImageDimensionsFromIIIF(String)
     * @verifies return empty array for null url
     */
    @Test
    void getImageDimensionsFromIIIF_shouldReturnEmptyArrayForNullUrl() {
        assertEquals(0, PhysicalDocumentBuilder.getImageDimensionsFromIIIF(null).length);
        assertEquals(0, PhysicalDocumentBuilder.getImageDimensionsFromIIIF("").length);
    }

    /**
     * @see PhysicalDocumentBuilder#getImageDimensionsFromIIIF(String)
     * @verifies return empty array for localhost url
     */
    @Test
    void getImageDimensionsFromIIIF_shouldReturnEmptyArrayForLocalhostUrl() {
        assertEquals(0, PhysicalDocumentBuilder.getImageDimensionsFromIIIF("http://localhost:8182/iiif/3/image/info.json").length);
        assertEquals(0, PhysicalDocumentBuilder.getImageDimensionsFromIIIF("http://127.0.0.1:8182/iiif/3/image/info.json").length);
    }

    /**
     * @see PhysicalDocumentBuilder#getImageDimensionsFromIIIF(String)
     * @verifies return empty array for private IP url
     */
    @Test
    void getImageDimensionsFromIIIF_shouldReturnEmptyArrayForPrivateIpUrl() {
        assertEquals(0, PhysicalDocumentBuilder.getImageDimensionsFromIIIF("http://192.168.1.100:8182/iiif/3/image/info.json").length);
        assertEquals(0, PhysicalDocumentBuilder.getImageDimensionsFromIIIF("http://10.0.0.5:8182/iiif/3/image/info.json").length);
        assertEquals(0, PhysicalDocumentBuilder.getImageDimensionsFromIIIF("http://169.254.169.254/latest/meta-data/info.json").length);
    }

    /**
     * @see PhysicalDocumentBuilder#getFilename(String)
     * @verifies extract plain file name for local file URI
     */
    @Test
    void getFilename_shouldExtractPlainFileNameForLocalFileUri() throws Exception {
        Path metPath = Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005.xml").toAbsolutePath();
        JDomXP xp = new JDomXP(JDomXP.readXmlFile(metPath.toAbsolutePath().toString()));
        PhysicalDocumentBuilder builder = new PhysicalDocumentBuilder(List.of("PRESENTATION"), Collections.emptyList(), Collections.emptyMap(),
                xp, null, null, DocType.PAGE);

        assertEquals("01.tif", builder.getFilename("file:///opt/digiverso/viewer/media/test_digiverso_tif_seb/01.tif"));
        // Regression for filenames containing an IIIF qualifier as substring (e.g. "_color"). Previously the IIIF
        // detection regex matched these and getFileNameFromIiifUrl returned a path segment like "digiverso.tif".
        assertEquals("02_color.tif", builder.getFilename("file:///opt/digiverso/viewer/media/test_digiverso_tif_seb/02_color.tif"));
        assertEquals("page_default.png", builder.getFilename("file:///opt/digiverso/viewer/media/foo/page_default.png"));
    }

    /**
     * @see PhysicalDocumentBuilder#getFilename(String)
     * @verifies extract original file name for IIIF url
     */
    @Test
    void getFilename_shouldExtractOriginalFileNameForIiifUrl() throws Exception {
        Path metPath = Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005.xml").toAbsolutePath();
        JDomXP xp = new JDomXP(JDomXP.readXmlFile(metPath.toAbsolutePath().toString()));
        PhysicalDocumentBuilder builder = new PhysicalDocumentBuilder(List.of("PRESENTATION"), Collections.emptyList(), Collections.emptyMap(),
                xp, null, null, DocType.PAGE);

        assertEquals("00000001.jpg",
                builder.getFilename("https://localhost:8080/viewer/rest/image/AC05725455/00000001.tif/full/!400,400/0/default.jpg"));
        assertEquals("AFE_1284_1999-17-557-1_a.jpg", builder.getFilename(
                "https://pecunia2.zaw.uni-heidelberg.de:49200/iiif/2/AFE_1284_1999-17-557-1_a.jpg/full/full/0/default.jpg"));
    }

    /**
     * @see PhysicalDocumentBuilder#getShapes(Integer,Element)
     * @verifies add parent page PHYSID to shape docs
     */
    @Test
    void getShapes_shouldAddParentPagePhysidToShapeDocs() throws Exception {
        Path metPath = Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005.xml").toAbsolutePath();
        JDomXP xp = new JDomXP(JDomXP.readXmlFile(metPath.toAbsolutePath().toString()));
        PhysicalDocumentBuilder builder = new PhysicalDocumentBuilder(List.of("PRESENTATION"), Collections.emptyList(), Collections.emptyMap(),
                xp, null, null, DocType.PAGE);

        Namespace nsMets = SolrIndexerDaemon.getInstance().getConfiguration().getNamespaces().get("mets");
        Element eleDiv = new Element("div", nsMets).setAttribute("ID", "PHYS_0007");
        Element eleFptr = new Element("fptr", nsMets).setAttribute("FILEID", "FILE_0006_PRESENTATION");
        Element eleSeq = new Element("seq", nsMets);
        eleSeq.addContent(new Element("area", nsMets).setAttribute("ID", "PHYS_0008").setAttribute("COORDS", "30,986,2440,2440"));
        eleSeq.addContent(new Element("area", nsMets).setAttribute("ID", "PHYS_0009").setAttribute("COORDS", "5,15,2464,971"));
        eleFptr.addContent(eleSeq);
        eleDiv.addContent(eleFptr);

        List<PhysicalElement> shapes = builder.getShapes(7, eleFptr);
        assertEquals(2, shapes.size());
        for (PhysicalElement shape : shapes) {
            assertEquals("PHYS_0007", shape.getDoc().getFieldValue(Indexer.FIELD_PHYSID_PARENT));
        }
        assertEquals("PHYS_0008", shapes.get(0).getDoc().getFieldValue(SolrConstants.PHYSID));
    }

    /**
     * @see PhysicalDocumentBuilder#getShapes(Integer,Element)
     * @verifies add time start and end for time areas
     */
    @Test
    void getShapes_shouldAddTimeStartAndEndForTimeAreas() throws Exception {
        Namespace nsMets = SolrIndexerDaemon.getInstance().getConfiguration().getNamespaces().get("mets");
        Element eleFptr = new Element("fptr", nsMets).setAttribute("FILEID", "FILE_0001_PRESENTATION");
        Element eleSeq = new Element("seq", nsMets);
        eleSeq.addContent(new Element("area", nsMets).setAttribute("ID", "PHYS_0002")
                .setAttribute("BETYPE", "TIME")
                .setAttribute("BEGIN", "00:00:00")
                .setAttribute("END", "00:04:11"));
        eleSeq.addContent(new Element("area", nsMets).setAttribute("ID", "PHYS_0003")
                .setAttribute("BETYPE", "TIME")
                .setAttribute("BEGIN", "00:04:11")
                .setAttribute("END", "00:07:55"));
        eleFptr.addContent(eleSeq);
        new Element("div", nsMets).setAttribute("ID", "PHYS_0001").addContent(eleFptr);

        List<PhysicalElement> shapes = createBuilder().getShapes(1, eleFptr);
        assertEquals(2, shapes.size());
        assertEquals("00:00:00", shapes.get(0).getDoc().getFieldValue(Indexer.FIELD_TIME_START));
        assertEquals("00:04:11", shapes.get(0).getDoc().getFieldValue(Indexer.FIELD_TIME_END));
        assertEquals("00:04:11", shapes.get(1).getDoc().getFieldValue(Indexer.FIELD_TIME_START));
        assertEquals("00:07:55", shapes.get(1).getDoc().getFieldValue(Indexer.FIELD_TIME_END));
    }

    /**
     * @see PhysicalDocumentBuilder#getShapes(Integer,Element)
     * @verifies ignore begin and end for non time areas
     */
    @Test
    void getShapes_shouldIgnoreBeginAndEndForNonTimeAreas() throws Exception {
        Namespace nsMets = SolrIndexerDaemon.getInstance().getConfiguration().getNamespaces().get("mets");
        Element eleFptr = new Element("fptr", nsMets).setAttribute("FILEID", "FILE_0001_PRESENTATION");
        Element eleSeq = new Element("seq", nsMets);
        eleSeq.addContent(new Element("area", nsMets).setAttribute("ID", "PHYS_0002")
                .setAttribute("BETYPE", "BYTE")
                .setAttribute("BEGIN", "0")
                .setAttribute("END", "1024"));
        eleSeq.addContent(new Element("area", nsMets).setAttribute("ID", "PHYS_0003").setAttribute("COORDS", "5,15,2464,971"));
        eleFptr.addContent(eleSeq);
        new Element("div", nsMets).setAttribute("ID", "PHYS_0001").addContent(eleFptr);

        List<PhysicalElement> shapes = createBuilder().getShapes(1, eleFptr);
        assertEquals(2, shapes.size());
        for (PhysicalElement shape : shapes) {
            Assertions.assertNull(shape.getDoc().getFieldValue(Indexer.FIELD_TIME_START));
            Assertions.assertNull(shape.getDoc().getFieldValue(Indexer.FIELD_TIME_END));
        }
    }

    private static PhysicalDocumentBuilder createBuilder() throws Exception {
        Path metPath = Paths.get("src/test/resources/METS/kleiuniv_PPN517154005/kleiuniv_PPN517154005.xml").toAbsolutePath();
        JDomXP xp = new JDomXP(JDomXP.readXmlFile(metPath.toAbsolutePath().toString()));
        return new PhysicalDocumentBuilder(List.of("PRESENTATION"), Collections.emptyList(), Collections.emptyMap(), xp, null, null, DocType.PAGE);
    }

}
