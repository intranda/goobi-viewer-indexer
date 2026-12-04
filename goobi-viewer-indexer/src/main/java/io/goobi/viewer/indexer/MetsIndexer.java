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

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.jdom2.Attribute;
import org.jdom2.Element;
import org.jdom2.JDOMException;
import org.jdom2.Namespace;

import io.goobi.viewer.indexer.exceptions.FatalIndexerException;
import io.goobi.viewer.indexer.exceptions.HTTPException;
import io.goobi.viewer.indexer.exceptions.IndexerException;
import io.goobi.viewer.indexer.helper.DateTools;
import io.goobi.viewer.indexer.helper.FileTools;
import io.goobi.viewer.indexer.helper.Hotfolder;
import io.goobi.viewer.indexer.helper.HttpConnector;
import io.goobi.viewer.indexer.helper.JDomXP;
import io.goobi.viewer.indexer.helper.JDomXP.FileFormat;
import io.goobi.viewer.indexer.helper.MetadataHelper;
import io.goobi.viewer.indexer.helper.SolrSearchIndex;
import io.goobi.viewer.indexer.helper.TextHelper;
import io.goobi.viewer.indexer.helper.Utils;
import io.goobi.viewer.indexer.model.GroupedMetadata;
import io.goobi.viewer.indexer.model.IndexObject;
import io.goobi.viewer.indexer.model.IndexingResult;
import io.goobi.viewer.indexer.model.IndexingResult.IndexingResultStatus;
import io.goobi.viewer.indexer.model.LuceneField;
import io.goobi.viewer.indexer.model.PhysicalElement;
import io.goobi.viewer.indexer.model.SolrConstants;
import io.goobi.viewer.indexer.model.SolrConstants.DocType;
import io.goobi.viewer.indexer.model.config.FieldConfig;
import io.goobi.viewer.indexer.model.config.XPathConfig;
import io.goobi.viewer.indexer.model.datarepository.DataRepository;
import io.goobi.viewer.indexer.model.writestrategy.AbstractWriteStrategy;
import io.goobi.viewer.indexer.model.writestrategy.ISolrWriteStrategy;

/**
 * Indexer implementation for METS/MODS documents.
 */
public class MetsIndexer extends Indexer {

    /** Logger for this class. */
    private static final Logger logger = LogManager.getLogger(MetsIndexer.class);

    /** Constant <code>PRESENTATION_FILEGROUP="PRESENTATION"</code> */
    public static final String PRESENTATION_FILEGROUP = "PRESENTATION";
    /** Constant <code>DEFAULT_FILEGROUP="DEFAULT"</code> */
    public static final String DEFAULT_FILEGROUP = "DEFAULT";
    /** Constant <code>OBJECT_FILEGROUP="OBJECT"</code> */
    public static final String OBJECT_FILEGROUP = "OBJECT";
    /** Constant <code>ALTO_FILEGROUP="ALTO"</code> */
    public static final String ALTO_FILEGROUP = "ALTO";
    /** Constant <code>FULLTEXT_FILEGROUP="FULLTEXT"</code> */
    public static final String FULLTEXT_FILEGROUP = "FULLTEXT";
    /** Constant <code>DOWNLOAD_FILEGROUP="DOWNLOAD"</code> */
    public static final String DOWNLOAD_FILEGROUP = "DOWNLOAD";
    /** Constant <code>ANCHOR_UPDATE_EXTENSION=".UPDATED"</code> */
    public static final String ANCHOR_UPDATE_EXTENSION = ".UPDATED";

    public static final String ATTRIBUTE_CONTENTIDS = "CONTENTIDS";

    protected static final String[] DATA_FOLDER_PARAMS =
            { DataRepository.PARAM_MEDIA, DataRepository.PARAM_FULLTEXT, DataRepository.PARAM_FULLTEXTCROWD, DataRepository.PARAM_ABBYY,
                    DataRepository.PARAM_TEIWC, DataRepository.PARAM_ALTO, DataRepository.PARAM_ALTOCROWD, DataRepository.PARAM_MIX,
                    DataRepository.PARAM_UGC, DataRepository.PARAM_CMS, DataRepository.PARAM_TEIMETADATA, DataRepository.PARAM_ANNOTATIONS,
                    DataRepository.PARAM_MEI, DataRepository.PARAM_TRANSCRIPT, DataRepository.PARAM_VTT };

    protected static final String XPATH_DMDSEC = "/mets:mets/mets:dmdSec[@ID='"; //NOSONAR XPath, not URI
    public static final String XPATH_FILE = "mets:file";
    /** Leading path (relative to the mets:mdWrap) of a MODS collection XPath; only such XPaths can be bootstrapped into new elements. */
    private static final String MODS_COLLECTION_XPATH_PREFIX = "mets:xmlData/mods:mods/";
    /** Matches a simple literal attribute predicate such as {@code @authority="ivdcc"} or {@code @authority='GDZ'} inside a collection XPath. */
    private static final Pattern COLLECTION_ATTRIBUTE_PREDICATE_PATTERN = Pattern.compile("@([\\w.-]+)\\s*=\\s*['\"]([^'\"]*)['\"]");
    protected static final String XPATH_FILEGRP = "/mets:mets/mets:fileSec/mets:fileGrp[@USE=\""; //NOSONAR XPath, not URI
    private static final String XPATH_ANCHOR_PI_PART =
            "/mets:mdWrap[@MDTYPE='MODS']/mets:xmlData/mods:mods/mods:relatedItem[@type='host']"
                    + "/mods:recordInfo/mods:recordIdentifier"; //NOSONAR XPathexpression , not URI

    private final List<String> availablePreferredImageFileGroups;
    private final Map<String, String> fileIdToFileGrpMap = new HashMap<>();
    private List<Element> eleListAllFileGroups = null;
    private volatile String useFileGroupGlobal = null;

    /**
     * Constructor.
     *
     * @param hotfolder a {@link io.goobi.viewer.indexer.helper.Hotfolder} object.
     * @should set attributes correctly
     */
    public MetsIndexer(Hotfolder hotfolder) {
        this(hotfolder, SolrIndexerDaemon.getInstance().getConfiguration().getMetsPreferredImageFileGroups());
    }

    public MetsIndexer(Hotfolder hotfolder, List<String> availablePreferredImageFileGroups) {
        super();
        this.hotfolder = hotfolder;
        this.availablePreferredImageFileGroups = availablePreferredImageFileGroups;
    }

    /**
     * 
     * @param hotfolder
     * @param httpConnector
     */
    public MetsIndexer(Hotfolder hotfolder, HttpConnector httpConnector) {
        this(hotfolder, httpConnector, SolrIndexerDaemon.getInstance().getConfiguration().getMetsPreferredImageFileGroups());
    }

    public MetsIndexer(Hotfolder hotfolder, HttpConnector httpConnector, List<String> availablePreferredImageFileGroups) {
        super(httpConnector);
        this.hotfolder = hotfolder;
        this.availablePreferredImageFileGroups = availablePreferredImageFileGroups;
    }

    /**
     * {@inheritDoc}
     * 
     * @should skip record file superseded by higher priority hotfolder
     */
    @Override
    public List<String> addToIndex(Path metsFile, Map<String, Boolean> reindexSettings) throws IOException {
        currentRecordFile = metsFile;
        try {
            return indexRecordFile(metsFile, reindexSettings);
        } finally {
            // Release the record lock acquired in index(), which is held for the post-processing
            unlockRecord();
            currentRecordFile = null;
        }
    }

    /**
     * Indexes the given record file and moves its data into the data repository (see {@link #addToIndex(Path, Map)}).
     *
     * @param metsFile Record file
     * @param reindexSettings
     * @return List of successfully indexed record identifiers
     * @throws IOException
     */
    private List<String> indexRecordFile(Path metsFile, Map<String, Boolean> reindexSettings) throws IOException {
        String fileNameRoot = FilenameUtils.getBaseName(metsFile.getFileName().toString());

        // Check data folders in the hotfolder
        Map<String, Path> dataFolders = checkDataFolders(hotfolder.getHotfolderPath(), fileNameRoot);

        // Use existing folders for those missing in the hotfolder
        checkReindexSettings(dataFolders, reindexSettings);

        IndexingResult result = index(metsFile, dataFolders, null,
                SolrIndexerDaemon.getInstance().getConfiguration().getPageCountStart(),
                dataFolders.containsKey(DataRepository.PARAM_DOWNLOAD_IMAGES_TRIGGER));
        if (IndexingResultStatus.SKIPPED.equals(result.getStatus())) {
            deleteSupersededRecordFile(metsFile, dataFolders, reindexSettings);
            return Collections.emptyList();
        }

        if (IndexingResultStatus.OK.equals(result.getStatus())) {
            String newMetsFileName = result.getRecordFileName();
            Path indexed = Paths.get(dataRepository.getDir(DataRepository.PARAM_INDEXED_METS).toAbsolutePath().toString(), newMetsFileName);
            if (metsFile.equals(indexed)) {
                return Collections.singletonList(result.getPi());
            }

            if (Files.exists(indexed)) {
                // Add a timestamp to the old file name
                String oldMetsFilename =
                        FilenameUtils.getBaseName(newMetsFileName) + "_" + LocalDateTime.now().format(DateTools.FORMATTER_BASIC_DATETIME) + ".xml";
                Path newFile = Paths.get(hotfolder.getUpdatedMets().toAbsolutePath().toString(), oldMetsFilename);
                Files.copy(indexed, newFile);
                logger.debug("Old METS file copied to '{}'.", newFile.toAbsolutePath());
            }
            Files.copy(metsFile, indexed, StandardCopyOption.REPLACE_EXISTING);
            dataRepository.checkOtherRepositoriesForRecordFileDuplicates(newMetsFileName, DataRepository.PARAM_INDEXED_METS,
                    hotfolder.getDataRepositoryStrategy().getAllDataRepositories());

            if (previousDataRepository != null) {
                // Move non-repository data folders to the selected repository
                previousDataRepository.moveDataFoldersToRepository(dataRepository, FilenameUtils.getBaseName(newMetsFileName));
            }

            // Copy and delete media folder
            int copiedMediaFiles = dataRepository.checkCopyAndDeleteDataFolder(result.getPi(), dataFolders, reindexSettings,
                    DataRepository.PARAM_MEDIA, hotfolder.getDataRepositoryStrategy().getAllDataRepositories());
            result.addCopiedDataFileCounts(Collections.singletonMap(DataRepository.PARAM_MEDIA, copiedMediaFiles));
            if (copiedMediaFiles > 0) {
                String msg = Utils.removeRecordImagesFromCache(FilenameUtils.getBaseName(newMetsFileName));
                if (msg != null) {
                    logger.debug(msg);
                }
            }

            // If full-text indexing was suppressed, remove previously indexed full-text from storage and prevent any incoming
            // hotfolder full-text from being promoted into the repository
            if (result.isFulltextSuppressed()) {
                deleteFulltextFoldersForRecord(dataRepository, dataFolders, reindexSettings, FilenameUtils.getBaseName(newMetsFileName));
            }

            // Copy data folders
            result.addCopiedDataFileCounts(dataRepository.copyAndDeleteAllDataFolders(result.getPi(), dataFolders, reindexSettings,
                    hotfolder.getDataRepositoryStrategy().getAllDataRepositories()));

            // Delete unsupported data folders
            hotfolder.deleteUnsupportedDataFolders(fileNameRoot);

            // success for goobi
            Path successFile = Paths.get(hotfolder.getSuccessFolder().toAbsolutePath().toString(), metsFile.getFileName().toString());
            try {
                Files.createFile(successFile);
                Files.setLastModifiedTime(successFile, FileTime.fromMillis(System.currentTimeMillis()));
            } catch (FileAlreadyExistsException e) {
                Files.delete(successFile);
                Files.createFile(successFile);
                Files.setLastModifiedTime(successFile, FileTime.fromMillis(System.currentTimeMillis()));
            }

            try {
                Files.delete(metsFile);
            } catch (IOException e) {
                logger.warn(LOG_COULD_NOT_BE_DELETED, metsFile.toAbsolutePath());
            }

            // Update data repository cache map in the Goobi viewer
            if (previousDataRepository != null) {
                try {
                    Utils.updateDataRepositoryCache(result.getPi(), dataRepository.getPath());
                } catch (HTTPException e) {
                    logger.error(e.getMessage(), e);
                }
            }
            prerenderPagePdfsIfRequired(result.getPi());
            recordIndexed(result);

            // Older copies of this record in lower-priority hotfolders must not overwrite this version
            SolrIndexerDaemon.getInstance().registerIndexedRecord(result.getPi(), hotfolder);

            return result.isSubmitPiToViewer() ? Collections.singletonList(result.getPi()) : Collections.emptyList();
        }

        // Error
        if (hotfolder.isDeleteContentFilesOnFailure()) {
            // Delete all data folders for this record from the hotfolder
            DataRepository.deleteDataFoldersFromHotfolder(dataFolders, reindexSettings);
        }
        handleError(metsFile, result.getError(), getSourceDocFormat());
        try {
            Files.delete(metsFile);
        } catch (IOException e) {
            logger.error(LOG_COULD_NOT_BE_DELETED, metsFile.toAbsolutePath());
        }

        return Collections.emptyList();
    }

    /**
     * Indexes the given METS file.
     *
     * @param metsFile {@link java.nio.file.Path}
     * @param dataFolders a {@link java.util.Map} object.
     * @param inWriteStrategy a {@link io.goobi.viewer.indexer.model.writestrategy.ISolrWriteStrategy} object.
     * @param pageCountStart Order number for the first page.
     * @param downloadExternalImages
     * @return {@link IndexingResult}
     * @should index record correctly
     * @should index metadata groups correctly
     * @should index multi volume records correctly
     * @should update record correctly
     * @should set access conditions correctly
     * @should write cms page texts into index
     * @should write shape metadata correctly
     * @should add time marks of mapped time areas to docstructs
     * @should keep volume count up to date in anchor
     * @should read datecreated from mets with correct time zone
     * @should not add dateupdated if value already exists
     * @should index page metadata correctly
     * @should flag anchor for reconciliation even if anchor not yet visible in index
     * @should set summary data on result
     * @should not create duplicate instances if same record indexed concurrently
     * @should replace uncommitted previous version with batched commits
     *
     */
    public IndexingResult index(Path metsFile, Map<String, Path> dataFolders, final ISolrWriteStrategy inWriteStrategy,
            int pageCountStart, boolean downloadExternalImages) {
        if (metsFile == null || !Files.exists(metsFile)) {
            throw new IllegalArgumentException("metsFile must point to an existing METS file.");
        }
        if (dataFolders == null) {
            throw new IllegalArgumentException("dataFolders may not be null.");
        }

        logger.debug("Indexing METS file '{}'...", metsFile.getFileName());
        ISolrWriteStrategy writeStrategy = inWriteStrategy;
        IndexingResult ret = new IndexingResult();
        try {
            initJDomXP(metsFile);
            IndexObject indexObj = new IndexObject(getNextIddoc());
            logger.debug("IDDOC: {}", indexObj.getIddoc());
            indexObj.setVolume(isVolume());
            logger.debug("Document is volume: {}", indexObj.isVolume());
            indexObj.setAnchor(isAnchor());
            Element structNode = findStructNode(indexObj);
            if (structNode == null) {
                throw new IndexerException("STRUCT NODE not found.");
            }

            indexObj.setRootStructNode(structNode);

            // set some simple data in den indexObject
            setSimpleData(indexObj);
            setUrn(indexObj);

            // Set PI
            String pi = validateAndApplyPI(findPI(getPiRootPath(indexObj.getDmdid())), indexObj, false);

            // Serialize with other record files carrying the same PI (other hotfolders, other file names)
            if (!lockRecord(pi)) {
                return skipSupersededRecord(ret, pi);
            }

            // Evaluate the full-text suppression trigger for this record
            this.suppressFulltext = isFulltextSuppressed();
            ret.setFulltextSuppressed(this.suppressFulltext);
            if (this.suppressFulltext) {
                logger.info("Full-text suppression triggered for record '{}'; full-text will not be indexed and existing full-text will be removed.",
                        pi);
            }

            // Determine the data repository to use
            selectDataRepository(indexObj, pi, metsFile, dataFolders);

            ret.setPi(pi).setRecordFileName(pi + FileTools.XML_EXTENSION);

            // Check and use old data folders, if no new ones found
            checkOldDataFolders(dataFolders, DATA_FOLDER_PARAMS, pi);

            if (writeStrategy == null) {
                // Request appropriate write strategy
                writeStrategy = AbstractWriteStrategy.create(metsFile, dataFolders, hotfolder);
            } else {
                logger.info("Solr write strategy injected by caller: {}", writeStrategy.getClass().getName());
            }

            prepareUpdate(indexObj);

            int hierarchyLevel = 0; // depth of the docstrct that has ISWORK (volume or monograph)
            if (indexObj.isVolume()) {
                // Find anchor document for this volume
                hierarchyLevel = 1;
                String anchorPi = getAnchorPi();
                if (StringUtils.isNotEmpty(anchorPi)) {
                    anchorPi = MetadataHelper.applyIdentifierModifications(anchorPi);
                    indexObj.setParentPI(anchorPi);
                    indexObj.setAnchorPI(anchorPi);
                    String[] fields = { SolrConstants.IDDOC, SolrConstants.DOCSTRCT };
                    String parentIddoc = null;
                    String parentDocstrct = null;
                    SolrDocumentList hits = SolrIndexerDaemon.getInstance()
                            .getSearchIndex()
                            .search(new StringBuilder().append(SolrConstants.PI).append(":\"").append(anchorPi).append('"').toString(),
                                    Arrays.asList(fields));
                    if (hits != null && hits.getNumFound() > 0) {
                        parentIddoc = (String) hits.get(0).getFieldValue(SolrConstants.IDDOC);
                        parentDocstrct = (String) hits.get(0).getFieldValue(SolrConstants.DOCSTRCT);
                    }
                    // Create parent IndexObject
                    if (anchorPi != null && parentIddoc != null) {
                        logger.debug("Creating anchor for '{}' (PI:{}, IDDOC:{})", indexObj.getIddoc(), anchorPi, parentIddoc);
                        IndexObject anchor = new IndexObject(parentIddoc, anchorPi);
                        if (Strings.CS.equals(anchor.getIddoc(), indexObj.getIddoc())) {
                            throw new IndexerException("Anchor and volume have the same IDDOC: " + indexObj.getIddoc());
                        }
                        // Set anchor properties manually because this IndexObject does not undergo the normal procedure
                        anchor.setAnchor(true);
                        anchor.setVolume(false);
                        if (parentDocstrct == null) {
                            logger.warn("Anchor docstruct not found in the index document, determining by volume type...");
                            parentDocstrct = "generic_anchor";
                        }
                        anchor.setType(parentDocstrct);
                        indexObj.setParent(anchor);
                    }
                }
            }

            // write opac url
            String opacXpath =
                    "/mets:mets/mets:amdSec/mets:digiprovMD[@ID='DIGIPROV']/mets:mdWrap[@OTHERMDTYPE='DVLINKS']"
                            + "/mets:xmlData/dv:links/dv:reference/text()"; //NOSONAR XPath, not URI
            String opacUrl = xp.evaluateToString(opacXpath, null);
            if (StringUtils.isEmpty(opacUrl)) {
                opacUrl = xp.evaluateToCdata(opacXpath, null);
            }
            logger.debug("OPACURL: {}", opacUrl);
            if (StringUtils.isNotEmpty(opacUrl)) {
                indexObj.addToLucene(SolrConstants.OPACURL, opacUrl.trim());
            }

            // Process TEI files
            if (dataFolders.get(DataRepository.PARAM_TEIMETADATA) != null) {
                MetadataHelper.processTEIMetadataFiles(indexObj, dataFolders.get(DataRepository.PARAM_TEIMETADATA));
            }

            // Process MEI files
            if (dataFolders.get(DataRepository.PARAM_MEI) != null) {
                MetadataHelper.processMEIFiles(indexObj, dataFolders.get(DataRepository.PARAM_MEI));
            }

            // put some simple data in lucene array
            indexObj.pushSimpleDataToLuceneArray();

            // Write metadata relative to the mdWrap
            logger.debug("'Collecting DMDSEC metadata");
            MetadataHelper.writeMetadataToObject(indexObj, xp.getMdWrap(indexObj.getDmdid()), "", xp);

            // Write root metadata (outside of MODS sections)
            logger.debug("Collecting root metadata");
            MetadataHelper.writeMetadataToObject(indexObj, xp.getRootElement(), "", xp);

            // If this is a volume (= has an anchor) that has already been indexed, copy access conditions from the anchor element
            if (indexObj.isVolume() && indexObj.getAccessConditions().isEmpty() && StringUtils.isNotEmpty(indexObj.getAnchorPI())) {
                indexObj.setAnchorPI(indexObj.getAnchorPI());
                SolrDocumentList hits = SolrIndexerDaemon.getInstance()
                        .getSearchIndex()
                        .search(SolrConstants.PI + ":\"" + indexObj.getAnchorPI() + '"', Collections.singletonList(SolrConstants.ACCESSCONDITION));
                if (hits != null && !hits.isEmpty()) {
                    Collection<Object> fields = hits.get(0).getFieldValues(SolrConstants.ACCESSCONDITION);
                    if (fields != null) {
                        for (Object o : fields) {
                            indexObj.getAccessConditions().add(o.toString());
                        }
                    } else {
                        logger.error(
                                "Anchor document '{}' has no ACCESSCONDITION values. Please check whether it is a proper anchor and not a group!",
                                indexObj.getAnchorPI());
                    }
                }
            }

            // Flag record identifier for submission to the viewer if it's linked to an archive node
            ret.setSubmitPiToViewer(indexObj.getLuceneFieldWithName(SolrConstants.EAD_NODE_ID) != null);

            // Set access conditions
            indexObj.writeAccessConditions(null);

            // Read DATECREATED/DATEUPDATED from METS
            indexObj.populateDateCreatedUpdated(getMetsCreateDate());

            // Write created/updated timestamps
            indexObj.writeDateModified(false);

            if (indexObj.isAnchor()) {
                // Anchors: add NUMVOLUMES
                indexObj.addToLucene(SolrConstants.ISANCHOR, "true");
                long numVolumes = SolrIndexerDaemon.getInstance()
                        .getSearchIndex()
                        .getNumHits(new StringBuilder(SolrConstants.PI_PARENT).append(":\"")
                                .append(indexObj.getPi())
                                .append('"')
                                .append(SolrConstants.SOLR_QUERY_AND)
                                .append(SolrConstants.ISWORK)
                                .append(SolrConstants.SOLR_QUERY_TRUE)
                                .toString());
                indexObj.addToLucene(SolrConstants.NUMVOLUMES, String.valueOf(numVolumes));
                logger.info("Added number of volumes: {}", numVolumes);
            } else {
                // Look for a download URL for the entire record
                collectDownloadUrl(indexObj);

                // Generate docs for all pages and add to the write strategy
                generatePageDocuments(writeStrategy, dataFolders, dataRepository, indexObj.getPi(), pageCountStart, downloadExternalImages);

                PhysicalDocumentBuilder downloadResourceBuilder =
                        new PhysicalDocumentBuilder(List.of(DocType.DOWNLOAD_RESOURCE.name()), eleListAllFileGroups, fileIdToFileGrpMap, xp,
                                httpConnector, dataRepository, DocType.DOWNLOAD_RESOURCE);
                Collection<PhysicalElement> downloadResources = Collections.emptyList();
                if (downloadResourceBuilder.isFileGroupExists()) {
                    downloadResources = downloadResourceBuilder.generatePageDocuments(dataFolders, pi, null, downloadExternalImages);
                    downloadResources.stream().map(PhysicalElement::getDoc).forEach(writeStrategy::addDoc);
                }

                for (PhysicalElement resource : downloadResources) {
                    int docsAdded = addGroupedMetadataDocsForPage(resource, pi, writeStrategy);
                    if (docsAdded > 0) {
                        logger.debug("Added {} grouped metadata for resource {}", docsAdded, resource.getOrder());
                    }
                }

                if (!downloadResources.isEmpty()) {
                    indexObj.addToLucene(SolrConstants.MDNUM_DOWNLOAD_RESOURCES, String.valueOf(downloadResources.size()));
                }

                // If images have been found for any page, set a boolean in the root doc indicating that the record does have images
                indexObj.addToLucene(FIELD_IMAGEAVAILABLE, String.valueOf(recordHasImages));

                // If full-text has been indexed for any page, set a boolean in the root doc indicating that the record does have full-text
                indexObj.addToLucene(SolrConstants.FULLTEXTAVAILABLE, String.valueOf(recordHasFulltext));

                // write all page URNs sequentially into one field
                generatePageUrns(indexObj);
                // Add THUMBNAIL,THUMBPAGENO,THUMBPAGENOLABEL
                // (must be done AFTER writeDateMondified(), writeAccessConditions() and generatePageDocuments()!)
                List<LuceneField> thumbnailFields = mapPagesToDocstruct(indexObj, null, true, writeStrategy, hierarchyLevel, useFileGroupGlobal);
                if (thumbnailFields != null) {
                    indexObj.getLuceneFields().addAll(thumbnailFields);
                }
                //add AccessConditions to downloadResources
                downloadResources.forEach(res -> addAccessConditionToPage(indexObj, res, true));
                //set mimetype to that of first download resource if no mimetype is set yetd
                if (indexObj.getLuceneFieldWithName(SolrConstants.MIMETYPE) == null && !downloadResources.isEmpty()) {
                    String resourceType = downloadResources.stream()
                            .map(res -> res.getDoc().getFieldValue(SolrConstants.MIMETYPE))
                            .filter(Objects::nonNull)
                            .map(Object::toString)
                            .findFirst()
                            .orElse("");
                    if (StringUtils.isNotBlank(resourceType)) {
                        indexObj.addToLucene(SolrConstants.MIMETYPE, resourceType);
                    }
                }

                // ISWORK only for non-anchors
                indexObj.addToLucene(SolrConstants.ISWORK, "true");
                logger.trace("ISWORK: {}", indexObj.getLuceneFieldWithName(SolrConstants.ISWORK).getValue());
            }

            // Add DEFAULT field
            if (StringUtils.isNotEmpty(indexObj.getDefaultValue())) {
                indexObj.addToLucene(SolrConstants.DEFAULT, cleanUpDefaultField(indexObj.getDefaultValue()));
                indexObj.setDefaultValue("");
            }

            // CMS texts
            if (dataFolders.get(DataRepository.PARAM_CMS) != null) {
                Path staticPageFolder = dataFolders.get(DataRepository.PARAM_CMS);
                if (Files.isDirectory(staticPageFolder)) {
                    try (DirectoryStream<Path> stream = Files.newDirectoryStream(staticPageFolder, "*.{xml,htm,html,xhtml}")) {
                        for (Path file : stream) {
                            // Add a new CMS_TEXT_* field for each file
                            String field = FilenameUtils.getBaseName(file.getFileName().toString()).toUpperCase();
                            String content = FileTools.readFileToString(file.toFile(), null);
                            String value = TextHelper.cleanUpHtmlTags(content);
                            indexObj.addToLucene(SolrConstants.PREFIX_CMS_TEXT + field, value);
                            indexObj.addToLucene(SolrConstants.CMS_TEXT_ALL, value);
                        }
                    }
                }
            }

            // Create group documents if this record is part of a group and no doc exists for that group yet
            addGroupThumbnailsFromFileGroups(indexObj, xp);
            addGroupDocs(indexObj, writeStrategy);

            // If this is a NEW volume, its anchor gained a volume: flag the anchor for deferred, coalesced
            // reconciliation of NUMVOLUMES + METS. Pure metadata updates (unchanged volume count) do not flag it,
            // and a bulk import of many volumes re-indexes the anchor once per batch instead of once per volume.
            // When volume collections are copied up into anchors, volume metadata updates must flag the anchor too, since a
            // changed collection does not change the volume count but still requires the anchor to be re-merged.
            // Flag by the anchor PI from this volume's METS rather than the parent object: the parent is only created if the anchor
            // doc is already visible in Solr, which it may not be yet (not committed, or indexed concurrently with this volume).
            if (indexObj.isVolume() && StringUtils.isNotEmpty(indexObj.getParentPI())
                    && (!indexObj.isUpdate() || hotfolder.isAddVolumeCollectionsToAnchor())) {
                logger.info("Volume of anchor '{}' - flagging anchor for reconciliation.", indexObj.getParentPI());
                hotfolder.flagAnchorForReconciliation(indexObj.getParentPI());
            }

            if (indexObj.isAnchor()) {
                // Concurrent writes to the same anchor (its Solr doc + METS file) are serialized by the record lock acquired above
                // Rebuild the anchor METS file so its logical structure lists all currently indexed volumes (priority queue).
                // Volume<->anchor association is via the stable PI_PARENT, so no IDDOC_PARENT repair of the volumes is needed.
                logger.debug("'{}' is an anchor file.", metsFile.getFileName());
                anchorMerge(indexObj);
            } else {
                // Index all child elements recursively
                List<IndexObject> childObjectList = indexAllChildren(indexObj, hierarchyLevel + 1, writeStrategy);
                indexObj.addChildMetadata(childObjectList);

                // Access conditions of docstructs mapped to shapes (mets:area) must also restrict the page containing them
                addShapeAccessConditionsToParentPages(writeStrategy);

                if (indexObj.getNumPages() > 0) {
                    // Write number of pages
                    indexObj.addToLucene(SolrConstants.NUMPAGES, String.valueOf(indexObj.getNumPages()));
                    if (indexObj.getFirstPageLabel() != null) {
                        indexObj.addToLucene(SolrConstants.ORDERLABELFIRST, indexObj.getFirstPageLabel());
                    }
                    if (indexObj.getLastPageLabel() != null) {
                        indexObj.addToLucene(SolrConstants.ORDERLABELLAST, indexObj.getLastPageLabel());
                    }
                    if (indexObj.getFirstPageLabel() != null && indexObj.getLastPageLabel() != null) {
                        indexObj.addToLucene("MD_ORDERLABELRANGE",
                                new StringBuilder(indexObj.getFirstPageLabel()).append(" - ").append(indexObj.getLastPageLabel()).toString());
                    }

                    // Add used-generated content docs
                    writeUserGeneratedContents(writeStrategy, dataFolders, indexObj);
                }
            }

            // Add grouped metadata as separate documents
            addGroupedMetadataDocs(writeStrategy, indexObj, indexObj.getGroupedMetadataFields(), indexObj.getIddoc());

            // Apply field modifications that should happen at the very end
            indexObj.applyFinalModifications();

            // WRITE TO SOLR (POINT OF NO RETURN: any indexObj modifications from here on will not be included in the index!)
            if (!iddocsToDelete.isEmpty()) {
                logger.info("Removing {} docs of the previous instance of this volume from the index...", iddocsToDelete.size());
                SolrIndexerDaemon.getInstance().getSearchIndex().deleteDocuments(new ArrayList<>(iddocsToDelete));
            }

            logger.debug("Writing document to index...");
            SolrInputDocument rootDoc = SolrSearchIndex.createDocument(indexObj.getLuceneFields());
            writeStrategy.setRootDoc(rootDoc);

            writeStrategy.writeDocs(SolrIndexerDaemon.getInstance().getConfiguration().isAggregateRecords());
            logger.debug("Finished writing data for '{}' to Solr.", pi);
            ret.setDocStructType(indexObj.getType()).setNumPages(recordNumPages).setNumSourcePages(recordNumSourcePages);
        } catch (InterruptedException e) {
            logger.error("Indexing of '{}' could not be finished due to an error.", metsFile.getFileName());
            logger.error(e.getMessage(), e);
            ret.setError(e.getMessage() != null ? e.getMessage() : e.getClass().getName());
            SolrIndexerDaemon.getInstance().getSearchIndex().rollback();
            Thread.currentThread().interrupt();
        } catch (FatalIndexerException | IndexerException | IOException | JDOMException | SolrServerException | SolrException e) {
            logger.error("Indexing of '{}' could not be finished due to an error.", metsFile.getFileName());
            logger.error(e.getMessage(), e);
            ret.setError(e.getMessage() != null ? e.getMessage() : e.getClass().getName());
            SolrIndexerDaemon.getInstance().getSearchIndex().rollback();
        } finally {
            unlockRecordAfterIndex();
            if (writeStrategy != null) {
                writeStrategy.cleanup();
            }
        }

        return ret;
    }

    /**
     * Generates a SolrInputDocument for each page that is mapped to a docstruct. Adds all page metadata except those that come from the owning
     * docstruct (such as docstruct iddoc, type, collection, etc.).
     *
     * @param writeStrategy a {@link io.goobi.viewer.indexer.model.writestrategy.ISolrWriteStrategy} object.
     * @param dataFolders a {@link java.util.Map} object.
     * @param dataRepository a {@link io.goobi.viewer.indexer.model.datarepository.DataRepository} object.
     * @param pi a {@link java.lang.String} object.
     * @param pageCountStart a int.
     * @param downloadExternalImages
     * @throws io.goobi.viewer.indexer.exceptions.FatalIndexerException
     * @throws InterruptedException if parallel processing of page documents gets interrupted
     * @return the collection of generated page documents
     * @should create documents for all mapped pages
     * @should set correct ORDER values
     * @should skip unmapped pages
     * @should switch to DEFAULT file group correctly
     * @should maintain page order after parallel processing
     */
    public Collection<PhysicalElement> generatePageDocuments(final ISolrWriteStrategy writeStrategy, final Map<String, Path> dataFolders,
            final DataRepository dataRepository, final String pi, int pageCountStart, boolean downloadExternalImages)
            throws InterruptedException, FatalIndexerException {
        collectFileGroupInfo();
        this.useFileGroupGlobal = selectImageFileGroup(downloadExternalImages);
        List<String> fileGroupList = getFileGroupsToUse(downloadExternalImages);
        if (StringUtils.isNotBlank(this.useFileGroupGlobal)) {
            PhysicalDocumentBuilder pageBuilder =
                    new PhysicalDocumentBuilder(fileGroupList, eleListAllFileGroups, fileIdToFileGrpMap, xp, httpConnector, dataRepository,
                            DocType.PAGE, suppressFulltext);
            Collection<PhysicalElement> pages = pageBuilder.generatePageDocuments(dataFolders, pi, pageCountStart, downloadExternalImages);
            pages.forEach(writeStrategy::addPage);
            this.recordHasImages = pageBuilder.isHasImages();
            this.recordHasFulltext = pageBuilder.isHasFulltext();
            this.recordNumPages = pageBuilder.getNumPages();
            this.recordNumSourcePages = pageBuilder.getNumSourcePages();
            // Add Solr docs for grouped page metadata
            for (PhysicalElement page : pages) {
                int docsAdded = addGroupedMetadataDocsForPage(page, pi, writeStrategy);
                if (docsAdded > 0) {
                    logger.debug("Added {} grouped metadata for page {}", docsAdded, page.getOrder());
                }
            }
            return pages;
        } else {
            return Collections.emptyList();
        }
    }

    public void collectFileGroupInfo() {
        logger.debug("Buidling fileId->fileGrp map...");
        String xpathFileGrpList = "/mets:mets/mets:fileSec/mets:fileGrp"; //NOSONAR XPath expression, not parameter
        eleListAllFileGroups = xp.evaluateToElements(xpathFileGrpList, null);
        logger.debug("Found {} file groups in document.", eleListAllFileGroups.size());
        fileIdToFileGrpMap.clear();
        for (Element eleFileGroup : eleListAllFileGroups) {
            String fileGrp = eleFileGroup.getAttributeValue("USE");
            for (Element eleFile : eleFileGroup.getChildren("file", SolrIndexerDaemon.getInstance().getConfiguration().getNamespaces().get("mets"))) {
                fileIdToFileGrpMap.put(eleFile.getAttributeValue("ID"), fileGrp);
            }
        }
    }

    /**
     * 
     * @param xp
     * @param filegroup
     * @return File name or path where USE="banner"; empty string if none found
     */
    private static String getFilePathBannerFromFileSec(JDomXP xp, String filegroup) {
        String filePathBanner = "";
        String xpath = XPATH_FILEGRP + filegroup + "\"]/mets:file[@USE=\"banner\"]/mets:FLocat/@xlink:href";
        filePathBanner = xp.evaluateToAttributeStringValue(xpath, null);
        if (StringUtils.isNotEmpty(filePathBanner)) {
            // Only extract file name if not URL
            if (!filePathBanner.startsWith("https://") && !filePathBanner.startsWith("http://")) {
                filePathBanner = FilenameUtils.getName(filePathBanner);
            }
            return filePathBanner;
        }
        return "";
    }

    /**
     * Looks up the first file in the given dedicated thumbnail file group (e.g. "TEASER") to use as THUMBNAIL. Unlike
     * {@link #getFileGroupsToUse(boolean)}, this file group never causes PAGE documents to be generated - it is only consulted here as a last
     * resort if no other representative image could be determined.
     *
     * @param xp
     * @param filegroup
     * @return String array of {file name or URL, mime type}; null if no image file found in that group
     */
    private static String[] getThumbnailFromDedicatedFileGroup(JDomXP xp, String filegroup) {
        String xpathHref = XPATH_FILEGRP + filegroup + "\"]/mets:file[1]/mets:FLocat/@xlink:href";
        String href = xp.evaluateToAttributeStringValue(xpathHref, null);
        if (StringUtils.isEmpty(href)) {
            return null;
        }

        String xpathMimetype = XPATH_FILEGRP + filegroup + "\"]/mets:file[1]/@MIMETYPE";
        String mimetype = xp.evaluateToAttributeStringValue(xpathMimetype, null);
        if (mimetype == null || !mimetype.startsWith("image")) {
            // Only use files that are actually images (e.g. not an HTML teaser text file in the same-named file group)
            return null;
        }

        String fileName = href;
        if (!href.startsWith("https://") && !href.startsWith("http://")) {
            fileName = FilenameUtils.getName(href);
        }
        return new String[] { fileName, mimetype };
    }

    /**
     * Adds a <code>THUMBNAIL_&lt;GROUPSUFFIX&gt;</code> field for each group of the given record whose image is contained in the dedicated file
     * group <code>&lt;GROUPSUFFIX&gt;-TEASER</code> (e.g. "PODCAST-TEASER" for <code>GROUPID_PODCAST</code>). Since group documents have no
     * media folder of their own, a local file is referenced as <code>&lt;record PI&gt;/&lt;file name&gt;</code>, i.e. in the media folder of
     * this record. Any existing value of that field (e.g. a configured image URL) is replaced. {@link #addGroupDocs(IndexObject, ISolrWriteStrategy)}
     * then moves the field to the group document as THUMBNAIL.
     *
     * @param indexObj Top level index object of the record
     * @param xp
     * @should add thumbnail from group teaser file group
     * @should replace configured group thumbnail
     * @should not add thumbnail if file group missing
     */
    static void addGroupThumbnailsFromFileGroups(IndexObject indexObj, JDomXP xp) {
        if (indexObj == null || xp == null || StringUtils.isEmpty(indexObj.getPi())) {
            return;
        }

        for (String groupIdField : indexObj.getGroupIds().keySet()) {
            String groupSuffix = groupIdField.replace(SolrConstants.PREFIX_GROUPID, "");
            String[] thumb = getThumbnailFromDedicatedFileGroup(xp, groupSuffix + "-TEASER");
            if (thumb == null) {
                continue;
            }
            String thumbnailField = SolrConstants.THUMBNAIL + "_" + groupSuffix;
            String value = thumb[0].startsWith("https://") || thumb[0].startsWith("http://") ? thumb[0] : indexObj.getPi() + "/" + thumb[0];
            indexObj.getLuceneFields().removeIf(field -> thumbnailField.equals(field.getField()));
            indexObj.addToLucene(thumbnailField, value);
            logger.debug("Using image from file group '{}-TEASER' as group thumbnail: {}", groupSuffix, value);
        }
    }

    /**
     *
     * @param xp
     * @param filegroup
     * @return {@link String}
     */
    private static String getFilePathBannerFromPhysicalStructMap(JDomXP xp, String filegroup) {
        String filePathBanner = "";
        String xpathFilePtr =
                "/mets:mets/mets:structMap[@TYPE='PHYSICAL']/mets:div[@TYPE='physSequence']"
                        + "/mets:div[@xlink:label=\"START_PAGE\"]/mets:fptr/@FILEID"; //NOSONAR XPath, not URI
        List<String> fileIds = xp.evaluateToAttributes(xpathFilePtr, null).stream().map(Attribute::getValue).toList();
        for (String fileId : fileIds) {
            String xpath = XPATH_FILEGRP + filegroup + "\"]/mets:file[@ID='" + fileId + "']/mets:FLocat/@xlink:href";
            filePathBanner = xp.evaluateToAttributeStringValue(xpath, null);
            if (StringUtils.isNotBlank(filePathBanner)) {
                return filePathBanner;
            }
        }
        return filePathBanner;
    }

    /**
     * Returns the IDs of all physical page elements in the physical structMap (no shapes), in document order.
     *
     * @return List of distinct page PHYSIDs; empty list if none found
     * @should return all page ids
     */
    List<String> getAllPagePhysIds() {
        List<String> ret = xp.evaluateToStringList(PhysicalDocumentBuilder.buildPagesXpathExpresson() + "/@ID", null);
        if (ret == null) {
            return Collections.emptyList();
        }

        return new ArrayList<>(new LinkedHashSet<>(ret));
    }

    /**
     * Generates thumbnail info fields for the given docstruct. Also generates page docs mapped to this docstruct. <code>IndexObj.topstructPi</code>
     * must be set before calling this method.
     * 
     * @param indexObj {@link IndexObject}
     * @param parentIndexObject
     * @param isWork
     * @param writeStrategy
     * @param depth Depth of the current docstruct in the docstruct hierarchy.
     * @param useFileGroup The fileGroup to use for file resources
     * @return {@link LuceneField}
     * @throws IndexerException -
     * @throws FatalIndexerException
     * @should treat top element as mapped to all pages if no pages mapped to it
     * @should not apply all pages fallback to non top elements
     */
    private List<LuceneField> mapPagesToDocstruct(IndexObject indexObj, final IndexObject parentIndexObject, boolean isWork,
            ISolrWriteStrategy writeStrategy, int depth, String useFileGroup) throws IndexerException, FatalIndexerException {
        if (StringUtils.isEmpty(indexObj.getLogId())) {
            throw new IndexerException("Object has no LOG_ID.");
        }

        // Determine all PHYSID mapped to the current LOGID
        String xpath = "/mets:mets/mets:structLink/mets:smLink[@xlink:from=\"" + indexObj.getLogId() + "\"]/@xlink:to";
        List<String> physIdList = xp.evaluateToStringList(xpath, null);
        boolean noPhysIdsMapped = physIdList == null || physIdList.isEmpty();
        List<PhysicalElement> pages = noPhysIdsMapped ? new ArrayList<>() : writeStrategy.getPagesForPhysIdList(physIdList);
        if (pages.isEmpty() && isWork) {
            // Incomplete mapping (pages only mapped to sub-elements): treat the top element as mapped to all pages,
            // so that it is indexed the same way as with a complete mapping
            List<PhysicalElement> allPages = writeStrategy.getPagesForPhysIdList(getAllPagePhysIds());
            if (!allPages.isEmpty()) {
                logger.warn("No pages mapped to top element '{}' - treating it as mapped to all {} pages.", indexObj.getLogId(),
                        allPages.size());
                pages = allPages;
            }
        }
        if (noPhysIdsMapped && pages.isEmpty()) {
            logger.warn("No pages mapped to '{}'.", indexObj.getLogId());
            return Collections.emptyList();
        }
        if (pages.isEmpty()) {
            logger.warn("No pages found for {}", indexObj.getLogId());
        }
        // Collections.sort(pageDocs, new SolrInputDocPageOrderComparator());
        Collections.sort(pages); // Mapping order may be shuffled, so restore page order

        // If this is a top struct element, look for a representative image
        String filePathBanner = null;
        if (isWork) {
            filePathBanner = getFilePathBannerFromFileSec(xp, useFileGroup);
            if (StringUtils.isNotBlank(filePathBanner)) {
                logger.info("Found representation thumbnail for {} in METS filesec: {}", indexObj.getLogId(), filePathBanner);
            } else {
                filePathBanner = getFilePathBannerFromPhysicalStructMap(xp, useFileGroup);
                if (StringUtils.isNotBlank(filePathBanner)) {
                    logger.info("Found representation thumbnail for {} in METS physical structMap: {}", indexObj.getLogId(), filePathBanner);
                } else if (SolrIndexerDaemon.getInstance().getConfiguration().isUseFirstPageAsDefaultRepresentative()
                        && StringUtils.isNotEmpty(indexObj.getThumbnailRepresent())) {
                    filePathBanner = indexObj.getThumbnailRepresent();
                    logger.debug("No representation thumbnail for {} found in METS, using previous file: {}", indexObj.getLogId(), filePathBanner);
                }
            }
        }
        boolean thumbnailSet = false;
        List<LuceneField> ret = new ArrayList<>();
        PhysicalElement firstPage = !pages.isEmpty() ? pages.get(0) : null;
        if (StringUtils.isEmpty(filePathBanner) && SolrIndexerDaemon.getInstance().getConfiguration().isUseFirstPageAsDefaultRepresentative()
                && firstPage != null) {
            // Add thumbnail information from the first page
            logger.debug("THUMBNAIL from first page");
            String thumbnailFileName = checkThumbnailFileName((String) firstPage.getDoc().getFieldValue(SolrConstants.FILENAME), firstPage.getDoc());
            ret.add(new LuceneField(SolrConstants.THUMBNAIL, thumbnailFileName));
            if (DocType.SHAPE.name().equals(firstPage.getDoc().getFieldValue(SolrConstants.DOCTYPE))) {
                ret.add(new LuceneField(SolrConstants.THUMBPAGENO, String.valueOf(firstPage.getDoc().getFieldValue("ORDER_PARENT"))));
            } else {
                ret.add(new LuceneField(SolrConstants.THUMBPAGENO, String.valueOf(firstPage.getDoc().getFieldValue(SolrConstants.ORDER))));
            }
            ret.add(new LuceneField(SolrConstants.THUMBPAGENOLABEL, (String) firstPage.getDoc().getFieldValue(SolrConstants.ORDERLABEL)));
            ret.add(new LuceneField(SolrConstants.MIMETYPE, (String) firstPage.getDoc().getFieldValue(SolrConstants.MIMETYPE)));
            thumbnailSet = true;
        }
        for (PhysicalElement page : pages) {
            String pageFileName = checkThumbnailFileName((String) page.getDoc().getFieldValue(SolrConstants.FILENAME), page.getDoc());
            String pageFileBaseName = FilenameUtils.getBaseName(pageFileName);
            // Add thumbnail information from the representative page
            if (!thumbnailSet && StringUtils.isNotEmpty(filePathBanner) && filePathBanner.equals(pageFileName)) {
                ret.add(new LuceneField(SolrConstants.THUMBNAIL, pageFileName));
                // THUMBNAILREPRESENT is just used to identify the presence of a custom
                // representation thumbnail to the indexer, it is not used in the viewer
                ret.add(new LuceneField(SolrConstants.THUMBNAILREPRESENT, pageFileName));
                ret.add(new LuceneField(SolrConstants.THUMBPAGENO, String.valueOf(page.getDoc().getFieldValue(SolrConstants.ORDER))));
                ret.add(new LuceneField(SolrConstants.THUMBPAGENOLABEL, (String) page.getDoc().getFieldValue(SolrConstants.ORDERLABEL)));
                ret.add(new LuceneField(SolrConstants.MIMETYPE, (String) page.getDoc().getFieldValue(SolrConstants.MIMETYPE)));
                thumbnailSet = true;
            }

            int currentDepth = -1;
            if (page.getDoc().getField(FIELD_OWNERDEPTH) != null) {
                currentDepth = (int) page.getDoc().getField(FIELD_OWNERDEPTH).getValue();
            }

            // Make sure IDDOC_OWNER of a page contains the IDDOC of the lowest possible mapped docstruct
            if (depth > currentDepth) {
                page.getDoc().setField(SolrConstants.IDDOC_OWNER, String.valueOf(indexObj.getIddoc()));
                page.getDoc().setField(FIELD_OWNERDEPTH, depth);

                // Add the parent document's LOGID value to the page
                page.getDoc().setField(SolrConstants.LOGID, indexObj.getLogId());

                // Add the parent document's structure element to the page
                page.getDoc().setField(SolrConstants.DOCSTRCT, indexObj.getType());

                // Add topstruct type to the page
                if (!page.getDoc().containsKey(SolrConstants.DOCSTRCT_TOP) && indexObj.getLuceneFieldWithName(SolrConstants.DOCSTRCT_TOP) != null) {
                    page.getDoc().setField(SolrConstants.DOCSTRCT_TOP, indexObj.getLuceneFieldWithName(SolrConstants.DOCSTRCT_TOP).getValue());
                }

                // Remove SORT_ fields from a previous, higher up docstruct
                Set<String> fieldsToRemove = new HashSet<>();
                for (String fieldName : page.getDoc().getFieldNames()) {
                    if (fieldName.startsWith(SolrConstants.PREFIX_SORT)) {
                        fieldsToRemove.add(fieldName);
                    }
                }
                for (String fieldName : fieldsToRemove) {
                    page.getDoc().removeField(fieldName);
                }
                //  Add this docstruct's SORT_* fields to page
                if (indexObj.getIddoc() != null && indexObj.getIddoc().equals(page.getDoc().getFieldValue(SolrConstants.IDDOC_OWNER))) {
                    for (LuceneField field : indexObj.getLuceneFields()) {
                        if (field.getField().startsWith(SolrConstants.PREFIX_SORT)) {
                            page.getDoc().addField(field.getField(), field.getValue());
                        }
                    }
                }
            }

            // Add PI_TOPSTRUCT
            if (page.getDoc().getField(SolrConstants.PI_TOPSTRUCT) == null) {
                page.getDoc().addField(SolrConstants.PI_TOPSTRUCT, indexObj.getTopstructPI());
            }
            // Add PI_ANCHOR
            if (StringUtils.isNotEmpty(indexObj.getAnchorPI()) && page.getDoc().getField(SolrConstants.PI_ANCHOR) == null) {
                page.getDoc().addField(SolrConstants.PI_ANCHOR, indexObj.getAnchorPI());
            }
            // Add GROUPID_*
            if (!indexObj.getGroupIds().isEmpty()) {
                for (String groupId : indexObj.getGroupIds().keySet()) {
                    if (!page.getDoc().containsKey(groupId)) {
                        page.getDoc().addField(groupId, indexObj.getLuceneFieldWithName(groupId).getValue());
                    }
                }
            }
            // Add DATAREPOSITORY
            if (page.getDoc().getField(SolrConstants.DATAREPOSITORY) == null && indexObj.getDataRepository() != null) {
                page.getDoc().addField(SolrConstants.DATAREPOSITORY, indexObj.getDataRepository());
            }
            if (page.getDoc().getField(SolrConstants.DATEUPDATED) == null && !indexObj.getDateUpdated().isEmpty()) {
                for (Long date : indexObj.getDateUpdated()) {
                    page.getDoc().addField(SolrConstants.DATEUPDATED, date);
                }
            }
            if (page.getDoc().getField(SolrConstants.DATEINDEXED) == null && !indexObj.getDateIndexed().isEmpty()) {
                for (Long date : indexObj.getDateIndexed()) {
                    page.getDoc().addField(SolrConstants.DATEINDEXED, date);
                }
            }

            addAccessConditionToPage(indexObj, page, depth > currentDepth);
            if (indexObj.getAccessConditions().isEmpty()) {
                logger.warn("{}: {} has no access conditions.", pageFileBaseName, indexObj.getIddoc());
            }

            // Add owner docstruct's metadata (tokenized only!) and SORT_* fields to the page
            Set<String> existingMetadataFieldNames = new HashSet<>();
            Set<String> existingSortFieldNames = new HashSet<>();
            for (String fieldName : page.getDoc().getFieldNames()) {
                if (SolrIndexerDaemon.getInstance()
                        .getConfiguration()
                        .getMetadataConfigurationManager()
                        .getFieldsToAddToPages()
                        .contains(fieldName)) {
                    for (Object value : page.getDoc().getFieldValues(fieldName)) {
                        existingMetadataFieldNames.add(new StringBuilder(fieldName).append(String.valueOf(value)).toString());
                    }
                } else if (fieldName.startsWith(SolrConstants.PREFIX_SORT)) {
                    existingSortFieldNames.add(fieldName);
                }
            }
            for (LuceneField field : indexObj.getLuceneFields()) {
                if (SolrIndexerDaemon.getInstance()
                        .getConfiguration()
                        .getMetadataConfigurationManager()
                        .getFieldsToAddToPages()
                        .contains(field.getField())
                        && !existingMetadataFieldNames.contains(new StringBuilder(field.getField()).append(field.getValue()).toString())) {
                    // Avoid duplicates (same field name + value)
                    page.getDoc().addField(field.getField(), field.getValue());
                    logger.debug("Added {}:{} to page {}", field.getField(), field.getValue(), page.getDoc().getFieldValue(SolrConstants.ORDER));
                } else if (field.getField().startsWith(SolrConstants.PREFIX_SORT) && !existingSortFieldNames.contains(field.getField())) {
                    // Only one instance of each SORT_ field may exist
                    page.getDoc().addField(field.getField(), field.getValue());
                }
            }

            // For shape page docs, create grouped metadata docs for their mapped docstruct
            if (DocType.SHAPE.name().equals(page.getDoc().getFieldValue(SolrConstants.DOCTYPE))) {
                // Time marks of time-based areas (e.g. chapters of an audio file) go directly to the mapped docstruct
                for (String timeField : new String[] { FIELD_TIME_START, FIELD_TIME_END }) {
                    Object timeValue = page.getDoc().getFieldValue(timeField);
                    if (timeValue != null) {
                        ret.add(new LuceneField(timeField, String.valueOf(timeValue)));
                    }
                }
                GroupedMetadata shapeGmd = new GroupedMetadata();
                shapeGmd.getFields().add(new LuceneField(SolrConstants.METADATATYPE, DocType.SHAPE.name()));
                shapeGmd.getFields().add(new LuceneField(SolrConstants.GROUPFIELD, String.valueOf(page.getDoc().getFieldValue(SolrConstants.IDDOC))));
                shapeGmd.getFields().add(new LuceneField(SolrConstants.LABEL, (String) page.getDoc().getFieldValue(FIELD_COORDS)));
                shapeGmd.getFields().add(new LuceneField(SolrConstants.LOGID, indexObj.getLogId()));
                shapeGmd.getFields().add(new LuceneField(FIELD_COORDS, (String) page.getDoc().getFieldValue(FIELD_COORDS)));
                shapeGmd.getFields().add(new LuceneField(FIELD_SHAPE, (String) page.getDoc().getFieldValue(FIELD_SHAPE)));
                shapeGmd.getFields().add(new LuceneField(SolrConstants.MD_VALUE, (String) page.getDoc().getFieldValue(FIELD_COORDS)));
                shapeGmd.getFields().add(new LuceneField(SolrConstants.ORDER, String.valueOf(page.getDoc().getFieldValue("ORDER_PARENT"))));
                // Add main value, otherwise the document will be skipped
                shapeGmd.setMainValue((String) page.getDoc().getFieldValue(FIELD_COORDS));
                indexObj.getGroupedMetadataFields().add(shapeGmd);
                // Make sure the shape metadata is on the lowest docstruct
                IndexObject useParentIndexObject = parentIndexObject;
                while (useParentIndexObject != null) {
                    if (useParentIndexObject.getGroupedMetadataFields().contains(shapeGmd)) {
                        useParentIndexObject.getGroupedMetadataFields().remove(shapeGmd);
                        logger.debug("removed shape metadata {} from {}", shapeGmd.getMainValue(), useParentIndexObject.getLogId());
                    }
                    useParentIndexObject = useParentIndexObject.getParent();
                }
                logger.debug("Mapped SHAPE document {} to {}", page.getDoc().getFieldValue(SolrConstants.ORDER), indexObj.getLogId());
            }

            // Update the doc in the write strategy (otherwise some implementations might ignore the changes).
            writeStrategy.updatePage(page);
        }

        // If a representative image is set but not mapped to any docstructs, do not use it
        if (!thumbnailSet && StringUtils.isNotEmpty(filePathBanner) && firstPage != null && firstPage.getDoc() != null) {
            logger.warn("Selected representative image '{}' is not mapped to any structure element - using first mapped image instead.",
                    filePathBanner);
            String pageFileName = checkThumbnailFileName((String) firstPage.getDoc().getFieldValue(SolrConstants.FILENAME), firstPage.getDoc());
            ret.add(new LuceneField(SolrConstants.THUMBNAIL, pageFileName));
            // THUMBNAILREPRESENT is just used to identify the presence of a custom representation thumbnail to the indexer,
            // it is not used in the viewer
            ret.add(new LuceneField(SolrConstants.THUMBNAILREPRESENT, pageFileName));
            ret.add(new LuceneField(SolrConstants.THUMBPAGENO, String.valueOf(firstPage.getDoc().getFieldValue(SolrConstants.ORDER))));
            ret.add(new LuceneField(SolrConstants.THUMBPAGENOLABEL, (String) firstPage.getDoc().getFieldValue(SolrConstants.ORDERLABEL)));
            ret.add(new LuceneField(SolrConstants.MIMETYPE, (String) firstPage.getDoc().getFieldValue(SolrConstants.MIMETYPE)));
        }

        // If still no representative image could be determined, fall back to the dedicated thumbnail file group (e.g. TEASER).
        // That file group never generates its own PAGE document, its file is only ever used as a THUMBNAIL source.
        if (isWork && !thumbnailSet) {
            String thumbnailFileGroup = SolrIndexerDaemon.getInstance().getConfiguration().getMetsThumbnailFileGroup();
            if (StringUtils.isNotBlank(thumbnailFileGroup)) {
                String[] thumb = getThumbnailFromDedicatedFileGroup(xp, thumbnailFileGroup);
                if (thumb != null) {
                    logger.debug("Using image from dedicated thumbnail file group '{}' as {}: {}", thumbnailFileGroup, SolrConstants.THUMBNAIL,
                            thumb[0]);
                    ret.add(new LuceneField(SolrConstants.THUMBNAIL, thumb[0]));
                    ret.add(new LuceneField(SolrConstants.MIMETYPE, thumb[1]));
                    thumbnailSet = true;
                }
            }
        }

        // Add the number of assigned pages and the labels of the first and last page to this structure element
        indexObj.setNumPages(pages.size());
        if (firstPage != null) {
            PhysicalElement lastPage = pages.get(pages.size() - 1);
            String firstPageLabel = (String) firstPage.getDoc().getFieldValue(SolrConstants.ORDERLABEL);
            String lastPageLabel = (String) lastPage.getDoc().getFieldValue(SolrConstants.ORDERLABEL);
            if (firstPageLabel != null && !"-".equals(firstPageLabel.trim())) {
                indexObj.setFirstPageLabel(firstPageLabel);
            }
            if (lastPageLabel != null && !"-".equals(lastPageLabel.trim())) {
                indexObj.setLastPageLabel(lastPageLabel);
            }
        }

        return ret;
    }

    /**
     * Adds the non-open access conditions of all SHAPE docs (docstructs mapped to a mets:area) to the page containing the shape. Since SHAPE
     * docs are not written to the index, restrictions mapped to an area would otherwise not apply to the page at all. A single restricted
     * shape restricts the entire page and replaces any OPENACCESS value of that page. Must be called after all docstructs have been mapped
     * to pages.
     *
     * @param writeStrategy
     * @throws FatalIndexerException
     * @should add restricted shape access conditions to parent page and remove open access
     * @should not change parent page if shape is open access
     * @should add access conditions from multiple shapes without duplicates
     */
    protected static void addShapeAccessConditionsToParentPages(ISolrWriteStrategy writeStrategy) throws FatalIndexerException {
        // Collect restrictive access conditions of all shapes, grouped by the PHYSID of their parent page
        Map<String, Set<String>> parentPhysIdAccessConditions = new LinkedHashMap<>();
        for (int order : writeStrategy.getPageOrderNumbers()) {
            SolrInputDocument doc = writeStrategy.getPageDocForOrder(order);
            if (doc == null || !DocType.SHAPE.name().equals(doc.getFieldValue(SolrConstants.DOCTYPE))
                    || doc.getFieldValues(SolrConstants.ACCESSCONDITION) == null) {
                continue;
            }
            String parentPhysId = (String) doc.getFieldValue(FIELD_PHYSID_PARENT);
            if (StringUtils.isEmpty(parentPhysId)) {
                logger.warn("Shape document {} has no parent PHYSID, cannot add its access conditions to the page.",
                        doc.getFieldValue(SolrConstants.PHYSID));
                continue;
            }
            for (Object obj : doc.getFieldValues(SolrConstants.ACCESSCONDITION)) {
                if (!SolrConstants.OPEN_ACCESS_VALUE.equals(obj)) {
                    parentPhysIdAccessConditions.computeIfAbsent(parentPhysId, k -> new LinkedHashSet<>()).add((String) obj);
                }
            }
        }

        for (Entry<String, Set<String>> entry : parentPhysIdAccessConditions.entrySet()) {
            for (PhysicalElement page : writeStrategy.getPagesForPhysIdList(Collections.singletonList(entry.getKey()))) {
                Set<String> accessConditions = new LinkedHashSet<>();
                if (page.getDoc().getFieldValues(SolrConstants.ACCESSCONDITION) != null) {
                    for (Object obj : page.getDoc().getFieldValues(SolrConstants.ACCESSCONDITION)) {
                        accessConditions.add((String) obj);
                    }
                }
                if (accessConditions.containsAll(entry.getValue()) && !accessConditions.contains(SolrConstants.OPEN_ACCESS_VALUE)) {
                    continue;
                }
                // Replace all page access conditions with the existing ones (minus OPENACCESS) plus those of the shapes
                accessConditions.remove(SolrConstants.OPEN_ACCESS_VALUE);
                accessConditions.addAll(entry.getValue());
                page.getDoc().removeField(SolrConstants.ACCESSCONDITION);
                for (String s : accessConditions) {
                    page.getDoc().addField(SolrConstants.ACCESSCONDITION, s);
                }
                writeStrategy.updatePage(page);
                logger.debug("Added shape access conditions {} to page {}", entry.getValue(), entry.getKey());
            }
        }
    }

    protected void addAccessConditionToPage(IndexObject indexObj, PhysicalElement page, boolean overrideOpenAccess) {
        // Add of each docstruct access conditions (no duplicates)
        Set<String> existingAccessConditions = new HashSet<>();
        if (page.getDoc().getFieldValues(SolrConstants.ACCESSCONDITION) != null) {
            for (Object obj : page.getDoc().getFieldValues(SolrConstants.ACCESSCONDITION)) {
                existingAccessConditions.add((String) obj);
            }
        }
        for (String s : indexObj.getAccessConditions()) {
            if (!existingAccessConditions.contains(s) && !SolrConstants.OPEN_ACCESS_VALUE.equals(s)) {
                // Override OPENACCESS if a different access condition comes from a lower docstruct
                if (overrideOpenAccess && existingAccessConditions.contains(SolrConstants.OPEN_ACCESS_VALUE)) {
                    // Remove all instances of ACCESSCONDITION, then re-add existing values (minus OPENACCSS)
                    page.getDoc().removeField(SolrConstants.ACCESSCONDITION);
                    for (String existingS : existingAccessConditions) {
                        if (!SolrConstants.OPEN_ACCESS_VALUE.equals(existingS)) {
                            page.getDoc().addField(SolrConstants.ACCESSCONDITION, existingS);
                        }
                    }
                }
                // Add new non-OPENACCESS condition
                page.getDoc().addField(SolrConstants.ACCESSCONDITION, s);
            } else if (SolrConstants.OPEN_ACCESS_VALUE.equals(s) && overrideOpenAccess) {
                // If OPENACCESS is on a lower docstruct, however, remove all previous access conditions and override with OPENACCESS
                page.getDoc().removeField(SolrConstants.ACCESSCONDITION);
                page.getDoc().addField(SolrConstants.ACCESSCONDITION, s);
            }
        }
    }

    /**
     * 
     * @param indexObj
     */
    public void collectDownloadUrl(final IndexObject indexObj) {
        String xpath = "/mets:mets/mets:structMap[@TYPE=\"PHYSICAL\"]/mets:div[@TYPE=\"physSequence\"]"; //NOSONAR XPath expression, not URI...
        List<Element> eleStructMapPhysSequenceList = xp.evaluateToElements(xpath, null);
        if (!eleStructMapPhysSequenceList.isEmpty()) {
            List<Element> eleFptrList =
                    eleStructMapPhysSequenceList.get(0)
                            .getChildren("fptr", SolrIndexerDaemon.getInstance().getConfiguration().getNamespaces().get("mets"));
            if (eleFptrList != null && !eleFptrList.isEmpty()) {
                for (Element eleFptr : eleFptrList) {
                    String fileID = eleFptr.getAttributeValue("FILEID");
                    String url = xp.evaluateToAttributeStringValue(
                            XPATH_FILEGRP + DOWNLOAD_FILEGROUP + "\"]/mets:file[@ID=\""
                                    + fileID + "\" and @MIMETYPE=\"text/html\"]/mets:FLocat[@LOCTYPE=\"URL\"]/@xlink:href",
                            null);
                    if (StringUtils.isNotEmpty(url)) {
                        indexObj.addToLucene(SolrConstants.DOWNLOAD_URL_EXTERNAL, url);
                        logger.info("Found external download URL: {}", url);
                    }
                }
            }
        }
    }

    /**
     * get a list of all filegroups to consider for media files to use. This includes the availablePreferredImageFileGroups as well as
     * {@link PRESENTATION_FILEGROUP} and {@link OBJECT_FILEGROUP}. If 'downloadExternalImages' is true, also include {@link DEFAULT_FILEGROUP} BEFORE
     * the {@link PRESENTATION_FILEGROUP}. Otherwise include {@link DEFAULT_FILEGROUP} if no {@link PRESENTATION_FILEGROUP} was found in the mets file
     * 
     * @param downloadExternalImages
     * @return Selected file group name
     */
    List<String> getFileGroupsToUse(boolean downloadExternalImages) {
        String xpath = "/mets:mets/mets:fileSec/mets:fileGrp"; //NOSONAR XPath, not URI
        List<Element> eleFileGrpList = xp.evaluateToElements(xpath, null);
        if (eleFileGrpList.isEmpty()) {
            logger.info("No file groups found.");
            return Collections.emptyList();
        }

        List<String> ret = new ArrayList<>(availablePreferredImageFileGroups);
        boolean presentationExists = eleFileGrpList.stream().anyMatch(ele -> PRESENTATION_FILEGROUP.equals(ele.getAttributeValue("USE")));
        ret.add(OBJECT_FILEGROUP);
        ret.add(PRESENTATION_FILEGROUP);
        int presentationIndex = ret.indexOf(PRESENTATION_FILEGROUP);
        if (downloadExternalImages) {
            ret.add(presentationIndex, DEFAULT_FILEGROUP);
        } else if (!presentationExists) {
            ret.add(DEFAULT_FILEGROUP);
        }

        return ret;
    }

    /**
     * 
     * @param downloadExternalImages
     * @return Selected file group name
     */
    String selectImageFileGroup(boolean downloadExternalImages) {
        String xpath = "/mets:mets/mets:fileSec/mets:fileGrp"; //NOSONAR XPath, not URI
        List<Element> eleFileGrpList = xp.evaluateToElements(xpath, null);
        if (eleFileGrpList.isEmpty()) {
            logger.info("No file groups found.");
            return "";
        }

        String ret = "";
        for (Element eleFileGrp : eleFileGrpList) {
            String use = eleFileGrp.getAttributeValue("USE");
            switch (use) {
                case DEFAULT_FILEGROUP:
                    if (!PRESENTATION_FILEGROUP.equals(ret) || downloadExternalImages) {
                        ret = use;
                    }
                    break;
                case PRESENTATION_FILEGROUP:
                    if (!downloadExternalImages) {
                        ret = use;
                    }
                    break;
                case OBJECT_FILEGROUP:
                    if (!PRESENTATION_FILEGROUP.equals(ret) && !DEFAULT_FILEGROUP.equals(ret)) {
                        ret = use;
                    }
                    break;
                default:
                    for (String g : availablePreferredImageFileGroups) {
                        if (g.equals(use)) {
                            return g;
                        }
                    }
                    break;
            }
        }

        return ret;
    }

    /**
     * Generate a single PhysicalElement from the given METS element 'eleStructMapPhysical' TODO Is this only used in unit tests?
     * 
     * @param fileGroup The fileGroup to use. If there is no reference to a file element within that filegroup, this method returns null
     * @param eleStructMapPhysical The pyhsical struct element in the mets structure to use
     * @param iddoc a unique identifier string
     * @param pi Identifier of the topstruct
     * @param inOrder order for this page. If null, the order is taken from the 'ORDER' attribute of eleStructMapPhysical
     * @param dataFolders Data folders containing related files
     * @param dataRepository The data repository to use
     * @param downloadExternalImages if true, download and store files locally from http(s) urls in the related files
     * @return a PhysicalElement page
     * @throws FatalIndexerException
     */
    PhysicalElement generatePageDocument(String fileGroup, Element eleStructMapPhysical, String iddoc, String pi, final Integer inOrder,
            final Map<String, Path> dataFolders, final DataRepository dataRepository, boolean downloadExternalImages) throws FatalIndexerException {
        if (eleListAllFileGroups == null) {
            throw new IllegalStateException("eleListAllFileGroups not initilized - run  buildfileGroupMap() first");
        }
        //        if (fileIdToFileGrpMap == null) {
        //            throw new IllegalStateException("fileIdToFileGrpMap not initilized - run  buildfileGroupMap() first");
        //        }
        PhysicalDocumentBuilder builder = new PhysicalDocumentBuilder(List.of(fileGroup), eleListAllFileGroups, fileIdToFileGrpMap, xp, httpConnector,
                dataRepository, DocType.PAGE);
        return builder.generatePageDocument(eleStructMapPhysical, iddoc, pi, inOrder, dataFolders, dataRepository, downloadExternalImages);
    }

    /**
     * Updates the anchor METS file by looking up all indexed children and updating the links. The updated anchor file is placed into the high
     * priority re-indexing queue.
     * 
     * @param indexObj {@link IndexObject}
     * @throws IndexerException in case of errors.
     * @throws IOException in case of errors.
     * @throws SolrServerException
     */
    private void anchorMerge(IndexObject indexObj) throws IndexerException, IOException, SolrServerException {
        logger.debug("anchorMerge: {}", indexObj.getPi());
        SolrDocumentList hits =
                SolrIndexerDaemon.getInstance()
                        .getSearchIndex()
                        .search(SolrConstants.PI_PARENT + ":\"" + indexObj.getPi() + '"' + SolrConstants.SOLR_QUERY_AND + SolrConstants.ISWORK
                                + SolrConstants.SOLR_QUERY_TRUE, null);
        if (hits.isEmpty()) {
            logger.warn("Anchor '{}' has no volumes, no merge needed.", indexObj.getPi());
            return;
        }

        Map<Long, String> childrenInfo = new HashMap<>();
        Map<String, String> labelInfo = new HashMap<>();
        Map<String, Long> orderInfo = new HashMap<>();
        Map<String, String> urnInfo = new HashMap<>();
        Map<String, String> typeInfo = new HashMap<>();
        List<String> childrenInfoUnsorted = new ArrayList<>();
        Map<String, List<String>> collectionsByField = new LinkedHashMap<>();
        boolean labelSort = false;
        // Collect volume info
        for (SolrDocument doc : hits) {
            if (collectVolumeInfo(doc, orderInfo, urnInfo, typeInfo, labelInfo, childrenInfo, collectionsByField, childrenInfoUnsorted,
                    hotfolder.getAddVolumeCollectionsToAnchorFields())) {
                labelSort = true;
            }
        }

        SortedMap<Long, String> sortedChildrenMap = null;
        List<Element> childrenE = new ArrayList<>();

        if (!labelSort) {
            sortedChildrenMap = new TreeMap<>(childrenInfo);
        } else {
            sortedChildrenMap = new TreeMap<>();
            for (String childrenPi : childrenInfo.values()) {
                childrenInfoUnsorted.add(childrenPi);
            }
            Collections.sort(childrenInfoUnsorted);
            for (int k = 0; k < childrenInfoUnsorted.size(); k++) {
                sortedChildrenMap.put(Long.valueOf(k), childrenInfoUnsorted.get(k));
            }
        }

        if (indexObj.getRootStructNode().getChildren().isEmpty()) {
            logger.error("Anchor file contains no child elements!");
            return;
        }

        // Merge anchor and volume collections and add them all to the anchor
        boolean newAnchorCollections = false;
        if (hotfolder.isAddVolumeCollectionsToAnchor()) {
            newAnchorCollections = addVolumeCollectionsToAnchor(indexObj, collectionsByField);
        }

        // Generate volume elements
        Element firstChild = indexObj.getRootStructNode().getChildren().get(0);
        for (int j = 0; j < sortedChildrenMap.size(); j++) {
            long currentNo = (Long) sortedChildrenMap.keySet().toArray()[j];
            String pi = sortedChildrenMap.get(currentNo);
            childrenE.add(generateVolumeElement(firstChild, j, pi, orderInfo.get(pi), urnInfo.get(pi), labelInfo.get(pi), typeInfo.get(pi)));
        }

        // Remove old children
        indexObj.getRootStructNode().removeContent();
        for (Element element : childrenE) {
            indexObj.getRootStructNode().addContent(element);
        }

        // Write XML file
        writeAnchorXmlFile(indexObj.getPi(), newAnchorCollections);
    }

    /**
     * 
     * @param doc
     * @param orderInfo
     * @param urnInfo
     * @param typeInfo
     * @param labelInfo
     * @param childrenInfo
     * @param collectionsByField collected volume collection values, keyed by Solr field name (populated for each field in collectionFields)
     * @param childrenInfoUnsorted
     * @param collectionFields Solr field names whose values are collected from the volume for merging into the anchor; may be empty
     * @return true if volumes are sorted by label; false otherwise
     * @throws IndexerException
     */
    private static boolean collectVolumeInfo(SolrDocument doc, Map<String, Long> orderInfo, Map<String, String> urnInfo, Map<String, String> typeInfo,
            Map<String, String> labelInfo, Map<Long, String> childrenInfo, Map<String, List<String>> collectionsByField,
            List<String> childrenInfoUnsorted, List<String> collectionFields) throws IndexerException {
        boolean ret = false;

        String pi = null;
        long num = 0;
        if (doc.getFieldValue(SolrConstants.PI) != null) {
            pi = (String) doc.getFieldValue(SolrConstants.PI);
            if (doc.getFieldValue(SolrConstants.CURRENTNOSORT) != null) {
                try {
                    if (doc.getFieldValue(SolrConstants.CURRENTNOSORT) instanceof Integer) {
                        // Compatibility mode with old indexes
                        num = (int) doc.getFieldValue(SolrConstants.CURRENTNOSORT);
                    } else {
                        num = (long) doc.getFieldValue(SolrConstants.CURRENTNOSORT);
                    }
                    orderInfo.put(pi, num);
                } catch (ClassCastException e) {
                    logger.error("'{}' is not a numerical value.", doc.getFieldValue(SolrConstants.CURRENTNOSORT));
                }
            } else {
                childrenInfoUnsorted.add(pi);
            }
        } else {
            throw new IndexerException("Volume PI could not be found!");
        }

        String label = "";
        if (doc.getFieldValue(SolrConstants.LABEL) != null) {
            label = doc.getFieldValue(SolrConstants.LABEL).toString();
        } else {
            label = "-";
            logger.warn("Volume label for '{}' could not be found.", pi);
        }

        // Read URN
        if (doc.getFieldValue(SolrConstants.URN) != null) {
            urnInfo.put(pi, (String) doc.getFieldValue(SolrConstants.URN));
        }
        // Read TYPE
        if (doc.getFieldValue(SolrConstants.DOCSTRCT) != null) {
            typeInfo.put(pi, (String) doc.getFieldValue(SolrConstants.DOCSTRCT));
        }

        labelInfo.put(pi, label);
        if (childrenInfoUnsorted.isEmpty()) {
            childrenInfo.put(num, pi);
        } else {
            // sort by label
            ret = true;
        }

        // Collect all configured volume collection fields (e.g. DC), keeping each field's values separate so they are merged back
        // into the matching anchor elements only.
        if (collectionFields != null) {
            for (String field : collectionFields) {
                Collection<Object> values = doc.getFieldValues(field);
                if (values == null) {
                    continue;
                }
                String splittingChar = getSplittingCharacter(field);
                List<String> fieldCollections = collectionsByField.computeIfAbsent(field, k -> new ArrayList<>());
                for (Object obj : values) {
                    String value = (String) obj;
                    if (StringUtils.isNotEmpty(splittingChar)) {
                        // Convert the indexed hierarchy separator "." back to the field's splitting character so the value round-trips
                        // to "." again when the rebuilt anchor is re-indexed (see MetadataHelper.toOneToken).
                        value = value.replace(".", splittingChar);
                    }
                    if (!fieldCollections.contains(value)) {
                        logger.debug("Found volume collection for field {}: {}", field, value);
                        fieldCollections.add(value);
                    }
                }
            }
        }

        return ret;
    }

    /**
     * Returns the configured splitting character for the given metadata field, or null if none is configured.
     *
     * @param field Solr field name
     * @return the splitting character; null if the field is not configured or has no splitting character
     */
    private static String getSplittingCharacter(String field) {
        List<FieldConfig> configs = SolrIndexerDaemon.getInstance()
                .getConfiguration()
                .getMetadataConfigurationManager()
                .getConfigurationListForField(field);
        if (configs != null) {
            for (FieldConfig config : configs) {
                if (StringUtils.isNotEmpty(config.getSplittingCharacter())) {
                    return config.getSplittingCharacter();
                }
            }
        }

        return null;
    }

    /**
     * 
     * @param firstChild
     * @param index
     * @param pi
     * @param order
     * @param urn
     * @param label
     * @param type
     * @return Volume element
     */
    private static Element generateVolumeElement(Element firstChild, int index, String pi, Long order, String urn, String label, String type) {
        Element child = firstChild.clone();

        // Set URN
        if (urn != null) {
            child.setAttribute(ATTRIBUTE_CONTENTIDS, urn);
        } else {
            child.removeAttribute(ATTRIBUTE_CONTENTIDS);
        }

        // Normalize LOGID
        String strIdTail = String.valueOf(index + 1);
        String strId = strIdTail;
        if (index < 10) {
            strId = "000" + strIdTail;
        } else if (index < 100) {
            strId = "00" + strIdTail;
        } else if (index < 1000) {
            strId = "0" + strIdTail;
        }

        // Set ORDER
        if (order != null) {
            child.setAttribute("ORDER", String.valueOf(order));
        }

        // Set LOGID
        child.setAttribute("ID", "LOG_" + strId);
        // Set LABEL
        child.setAttribute(SolrConstants.LABEL, label);

        // Set TYPE
        if (type != null) {
            child.setAttribute("TYPE", type);
        }

        // URL
        Namespace nsMets = SolrIndexerDaemon.getInstance().getConfiguration().getNamespaces().get("mets");
        Namespace nsXlink = SolrIndexerDaemon.getInstance().getConfiguration().getNamespaces().get("xlink");
        Element mptr = child.getChild("mptr", nsMets);
        String href = mptr.getAttribute("href", nsXlink).getValue();
        if (href.contains("=")) {
            // Resolver URL has a paramater name
            int i = href.indexOf('=');
            href = href.substring(0, i + 1);
        } else {
            // Resolver URL has no parameter name (/ppnresolver/?)
            int i = href.indexOf('?');
            href = href.substring(0, i + 1);
        }
        Attribute attr = new Attribute("href", href + pi, nsXlink);
        mptr.setAttribute(attr);

        return child;
    }

    private void writeAnchorXmlFile(String pi, boolean newAnchorCollections) {
        String extension;
        if (newAnchorCollections) {
            extension = FileTools.XML_EXTENSION;
            logger.info("Anchor document '{}' has received new collection entries and will be reindexed immediately.", pi);
        } else {
            extension = ANCHOR_UPDATE_EXTENSION;
        }

        Path updatedAnchorFile =
                Utils.getCollisionFreeDataFilePath(hotfolder.getHotfolderPath().toAbsolutePath().toString(), pi, "#", extension);

        // The path is already reserved (an empty file exists), so gate the enqueue on the actual write success
        // rather than on Files.exists(), and clean up the empty reservation if writing failed.
        boolean written = xp.writeDocumentToFile(updatedAnchorFile.toAbsolutePath().toString());
        if (written) {
            hotfolder.getHighPriorityQueue().add(updatedAnchorFile);
        } else {
            try {
                Files.deleteIfExists(updatedAnchorFile);
            } catch (IOException e) {
                logger.warn("Could not remove empty reserved anchor file '{}': {}", updatedAnchorFile, e.getMessage());
            }
        }
    }

    /**
     * Merges the collected volume collection values into the anchor's MODS section, one configured field at a time. If the anchor already
     * contains matching collection elements for a field they are used as a template; otherwise a new element is synthesized from the field's
     * configured XPath so an anchor that has no collection of its own still receives its volumes' collections.
     *
     * @param indexObj the anchor {@link IndexObject}
     * @param collectionsByField collected volume collection values keyed by Solr field name
     * @return true if new collections were added; false otherwise
     */
    protected boolean addVolumeCollectionsToAnchor(IndexObject indexObj, Map<String, List<String>> collectionsByField) {
        List<Element> eleDmdSecList =
                xp.evaluateToElements(XPATH_DMDSEC + indexObj.getDmdid() + "']/mets:mdWrap[@MDTYPE='MODS' or @MDTYPE='MARC']", null);
        if (eleDmdSecList == null || eleDmdSecList.isEmpty()) {
            logger.error("Could not find the MODS section for '{}'", indexObj.getDmdid());
            return false;
        }
        Element eleDmdSec = eleDmdSecList.get(0);
        List<Element> eleModsList = xp.evaluateToElements("mets:xmlData/mods:mods", eleDmdSec); // TODO MARC
        if (eleModsList == null || eleModsList.isEmpty()) {
            logger.error("Could not find the MODS section for '{}'", indexObj.getDmdid());
            return false;
        }
        Element eleMods = eleModsList.get(0);

        boolean ret = false;
        for (Map.Entry<String, List<String>> entry : collectionsByField.entrySet()) {
            if (mergeFieldCollectionsIntoAnchor(entry.getKey(), entry.getValue(), eleDmdSec, eleMods)) {
                ret = true;
            }
        }

        return ret;
    }

    /**
     * Merges the given collection values for a single field into the anchor's MODS section, using existing collection elements as a template
     * when present or synthesizing a new element otherwise.
     *
     * @param field Solr field name
     * @param collections collection values gathered from the volumes for this field; anchor values are merged in and the list is sorted
     * @param eleDmdSec the anchor's mets:mdWrap element (XPath evaluation context)
     * @param eleMods the anchor's mods:mods element to add/remove collection elements from
     * @return true if new collection values were added to the anchor; false otherwise
     */
    private boolean mergeFieldCollectionsIntoAnchor(String field, List<String> collections, Element eleDmdSec, Element eleMods) {
        List<FieldConfig> collectionConfigFields = SolrIndexerDaemon.getInstance()
                .getConfiguration()
                .getMetadataConfigurationManager()
                .getConfigurationListForField(field);
        if (collectionConfigFields == null) {
            return false;
        }
        logger.debug("Found {} config items for {}", collectionConfigFields.size(), field);
        for (FieldConfig item : collectionConfigFields) {
            for (XPathConfig xPathConfig : item.getxPathConfigurations()) {
                List<Element> eleCollectionList = xp.evaluateToElements(xPathConfig.getxPath(), eleDmdSec);
                if (eleCollectionList != null && !eleCollectionList.isEmpty()) {
                    logger.debug("XPath used for collections in this document: {}", xPathConfig.getxPath());
                    for (Element eleCollection : eleCollectionList) {
                        String oldCollection = eleCollection.getTextTrim().toLowerCase();
                        if (StringUtils.isNotEmpty(xPathConfig.getPrefix())) {
                            oldCollection = xPathConfig.getPrefix() + oldCollection;
                        }
                        if (StringUtils.isNotEmpty(xPathConfig.getSuffix())) {
                            oldCollection = oldCollection + xPathConfig.getSuffix();
                        }
                        if (!collections.contains(oldCollection)) {
                            collections.add(oldCollection);
                            logger.debug("Found anchor collection: {}", oldCollection);
                        }
                    }
                    Collections.sort(collections);
                    boolean added = collections.size() > eleCollectionList.size();
                    Element eleCollectionTemplate = eleCollectionList.get(0);
                    // Remove old collection elements
                    for (Element eleOldCollection : eleCollectionList) {
                        eleMods.removeContent(eleOldCollection);
                        logger.debug("Removing collection from the anchor: {}", eleOldCollection.getText());
                    }
                    // Add new collection elements
                    for (String collection : collections) {
                        Element eleNewCollection = eleCollectionTemplate.clone();
                        eleNewCollection.setText(collection);
                        eleMods.addContent(eleNewCollection);
                        logger.debug("Adding collection to the anchor: {}", collection);
                    }
                    return added;
                }
            }
        }

        // The anchor has no existing collection element for this field: synthesize one so its volumes' collections are still added.
        return bootstrapFieldCollections(field, collections, collectionConfigFields, eleMods);
    }

    /**
     * Creates new collection elements in the anchor's MODS section for a field that has no existing collection element, synthesizing the
     * element from the field's first usable configured XPath.
     *
     * @param field Solr field name (for logging)
     * @param collections collection values to add
     * @param collectionConfigFields the field's configuration
     * @param eleMods the anchor's mods:mods element
     * @return true if elements were created; false if no suitable XPath could be used
     */
    private boolean bootstrapFieldCollections(String field, List<String> collections, List<FieldConfig> collectionConfigFields, Element eleMods) {
        if (collections.isEmpty()) {
            return false;
        }
        for (FieldConfig item : collectionConfigFields) {
            for (XPathConfig xPathConfig : item.getxPathConfigurations()) {
                Element template = buildCollectionElement(xPathConfig.getxPath());
                if (template != null) {
                    Collections.sort(collections);
                    for (String collection : collections) {
                        Element eleNewCollection = template.clone();
                        eleNewCollection.setText(collection);
                        eleMods.addContent(eleNewCollection);
                        logger.debug("Bootstrapping collection element for field {} in the anchor: {}", field, collection);
                    }
                    return true;
                }
            }
        }
        logger.warn("Cannot add volume collections for field '{}' to the anchor: no configured XPath can be used to create a collection "
                + "element (the anchor has no existing collection element to use as a template).", field);
        return false;
    }

    /**
     * Builds an empty JDOM element matching the last location step of the given MODS collection XPath, so a value placed in it is re-matched by
     * the same XPath when the anchor is re-indexed. Only single mods-subtree element steps are supported; attribute steps (e.g.
     * {@code .../@valueURI}), deeper paths and non-mods or unknown namespace prefixes yield null.
     *
     * @param xpath configured metadata XPath
     * @return a new element with the resolved namespace and any literal attribute predicate set; null if the step cannot be represented as an
     *         element under mods:mods
     */
    Element buildCollectionElement(String xpath) {
        if (StringUtils.isEmpty(xpath) || !xpath.startsWith(MODS_COLLECTION_XPATH_PREFIX)) {
            return null;
        }
        String step = xpath.substring(MODS_COLLECTION_XPATH_PREFIX.length());
        // Only a single element step (no further navigation, no attribute selection) can be synthesized under mods:mods
        if (step.isEmpty() || step.startsWith("@") || step.contains("/")) {
            return null;
        }
        String qName = step;
        String predicate = null;
        int bracket = step.indexOf('[');
        if (bracket >= 0) {
            qName = step.substring(0, bracket);
            predicate = step.substring(bracket);
        }
        int colon = qName.indexOf(':');
        if (colon < 0) {
            return null;
        }
        String prefix = qName.substring(0, colon);
        String localName = qName.substring(colon + 1);
        Namespace ns = SolrIndexerDaemon.getInstance().getConfiguration().getNamespaces().get(prefix);
        if (ns == null || localName.isEmpty()) {
            return null;
        }
        Element element = new Element(localName, ns);
        // Apply a simple literal attribute predicate (e.g. [@authority="ivdcc"]) so the created element is re-matched by the XPath. For an
        // or-joined list the first literal is used; a non-attribute predicate such as [not(@*)] leaves the element without attributes.
        if (predicate != null) {
            Matcher matcher = COLLECTION_ATTRIBUTE_PREDICATE_PATTERN.matcher(predicate);
            if (matcher.find()) {
                element.setAttribute(matcher.group(1), matcher.group(2));
            }
        }

        return element;
    }

    /**
     * Recursively re-indexes the logical docstruct subtree of the node represented by the given IndexObject.
     * 
     * @param parentIndexObject {@link IndexObject}
     * @param depth OBSOLETE
     * @param writeStrategy
     * @return List of <code>LuceneField</code>s to inherit up the hierarchy.
     * @throws IOException
     * @throws FatalIndexerException
     */
    protected List<IndexObject> indexAllChildren(IndexObject parentIndexObject, int depth, ISolrWriteStrategy writeStrategy)
            throws IOException, FatalIndexerException {
        logger.trace("indexAllChildren");
        List<IndexObject> ret = new ArrayList<>();

        List<Element> childrenNodeList = xp.evaluateToElements("mets:div", parentIndexObject.getRootStructNode());
        for (int i = 0; i < childrenNodeList.size(); i++) {
            Element node = childrenNodeList.get(i);
            IndexObject indexObj = new IndexObject(getNextIddoc());
            indexObj.setRootStructNode(node);
            indexObj.setParent(parentIndexObject);
            indexObj.setTopstructPI(parentIndexObject.getTopstructPI());
            indexObj.getParentLabels().add(parentIndexObject.getLabel());
            indexObj.getParentLabels().addAll(parentIndexObject.getParentLabels());
            if (StringUtils.isNotEmpty(parentIndexObject.getDataRepository())) {
                indexObj.setDataRepository(parentIndexObject.getDataRepository());
            }
            setSimpleData(indexObj);
            indexObj.pushSimpleDataToLuceneArray();
            setUrn(indexObj);

            // Set parent's DATEUPDATED value (needed for OAI)
            for (Long dateUpdated : parentIndexObject.getDateUpdated()) {
                if (!indexObj.getDateUpdated().contains(dateUpdated)) {
                    indexObj.getDateUpdated().add(dateUpdated);
                    indexObj.addToLucene(SolrConstants.DATEUPDATED, String.valueOf(dateUpdated));
                }
            }

            // write metadata
            if (StringUtils.isNotEmpty(indexObj.getDmdid())) {
                MetadataHelper.writeMetadataToObject(indexObj, xp.getMdWrap(indexObj.getDmdid()), "", xp);
            }

            // Inherit PI_ANCHOR value
            if (parentIndexObject.getLuceneFieldWithName(SolrConstants.PI_ANCHOR) != null) {
                indexObj.addToLucene(parentIndexObject.getLuceneFieldWithName(SolrConstants.PI_ANCHOR), false);
            }
            // Inherit GROUPID_* fields (skip if child already has its own value from its dmdSec)
            if (!parentIndexObject.getGroupIds().isEmpty()) {
                for (String groupId : parentIndexObject.getGroupIds().keySet()) {
                    if (indexObj.getLuceneFieldWithName(groupId) == null) {
                        indexObj.addToLucene(parentIndexObject.getLuceneFieldWithName(groupId), false);
                    }
                }
            }

            // Add parent's metadata and SORT_* fields to this docstruct
            for (LuceneField field : parentIndexObject.getLuceneFields()) {
                if (SolrIndexerDaemon.getInstance()
                        .getConfiguration()
                        .getMetadataConfigurationManager()
                        .getFieldsToAddToChildren()
                        .contains(field.getField())) {
                    // Avoid duplicates (same field name + value)
                    indexObj.addToLucene(new LuceneField(field.getField(), field.getValue()), true);

                    logger.debug("Added {}:{} to child element {}", field.getField(), field.getValue(), indexObj.getLogId());
                } else if (field.getField().startsWith(SolrConstants.PREFIX_SORT)) {
                    // Only one instance of each SORT_ field may exist
                    indexObj.addToLucene(new LuceneField(field.getField(), field.getValue()), true);
                }
            }

            indexObj.writeAccessConditions(parentIndexObject);

            // Generate thumbnail info and page docs for this docstruct. PI_TOPSTRUCT must be set at this point!
            if (StringUtils.isNotEmpty(indexObj.getLogId())) {
                try {
                    List<LuceneField> thumbnailFields =
                            mapPagesToDocstruct(indexObj, parentIndexObject, false, writeStrategy, depth, useFileGroupGlobal);
                    if (thumbnailFields != null) {
                        indexObj.getLuceneFields().addAll(thumbnailFields);
                    }
                    // Write number of pages and first/last page labels for this docstruct
                    if (indexObj.getNumPages() > 0) {
                        indexObj.addToLucene(SolrConstants.NUMPAGES, String.valueOf(indexObj.getNumPages()));
                        if (indexObj.getFirstPageLabel() != null) {
                            indexObj.addToLucene(SolrConstants.ORDERLABELFIRST, indexObj.getFirstPageLabel());
                        }
                        if (indexObj.getLastPageLabel() != null) {
                            indexObj.addToLucene(SolrConstants.ORDERLABELLAST, indexObj.getLastPageLabel());
                        }
                        if (indexObj.getFirstPageLabel() != null && indexObj.getLastPageLabel() != null) {
                            indexObj.addToLucene("MD_ORDERLABELRANGE",
                                    new StringBuilder(indexObj.getFirstPageLabel()).append(" - ").append(indexObj.getLastPageLabel()).toString());
                        }
                    }

                } catch (IndexerException e) {
                    logger.warn(e.getMessage());
                }
            }

            // Add own and all ancestor LABEL values to the DEFAULT field
            StringBuilder sbDefaultValue = new StringBuilder();
            sbDefaultValue.append(indexObj.getDefaultValue());
            String labelWithSpaces = new StringBuilder(" ").append(indexObj.getLabel()).append(' ').toString();
            if (StringUtils.isNotEmpty(indexObj.getLabel()) && !sbDefaultValue.toString().contains(labelWithSpaces)) {
                sbDefaultValue.append(labelWithSpaces);
            }
            if (SolrIndexerDaemon.getInstance().getConfiguration().isAddLabelToChildren()) {
                for (String label : indexObj.getParentLabels()) {
                    String parentLabelWithSpaces = new StringBuilder(" ").append(label).append(' ').toString();
                    if (StringUtils.isNotEmpty(label) && !sbDefaultValue.toString().contains(parentLabelWithSpaces)) {
                        sbDefaultValue.append(parentLabelWithSpaces);
                    }
                }
            }

            indexObj.setDefaultValue(sbDefaultValue.toString());

            // Add DEFAULT field
            if (StringUtils.isNotEmpty(indexObj.getDefaultValue())) {
                indexObj.addToLucene(SolrConstants.DEFAULT, cleanUpDefaultField(indexObj.getDefaultValue()));
                // Add default value to parent doc
                indexObj.setDefaultValue("");
            }

            // Recursively index child elements 
            List<IndexObject> childObjectList = indexAllChildren(indexObj, depth + 1, writeStrategy);

            // METADATA UPWARD INHERITANCE

            // Add recursively collected child metadata fields that are configured to be inherited up
            indexObj.addChildMetadata(childObjectList);

            // Add fields configured to be inherited up to the return list (after adding child metadata first!)
            for (LuceneField field : indexObj.getLuceneFields()) {
                if (SolrIndexerDaemon.getInstance()
                        .getConfiguration()
                        .getMetadataConfigurationManager()
                        .getFieldsToAddToParents()
                        .contains(field.getField())) {
                    // Add only to topstruct
                    indexObj.getFieldsToInheritToParents().add(field.getField());
                    field.setSkip(true);
                } else if (SolrIndexerDaemon.getInstance()
                        .getConfiguration()
                        .getMetadataConfigurationManager()
                        .getFieldsToAddToParents()
                        .contains("!" + field.getField())) {
                    // Add to entire hierarchy
                    indexObj.getFieldsToInheritToParents().add(field.getField());
                }
            }
            // Add grouped fields configured to be inherited up to the return list (after adding child metadata first!)
            for (GroupedMetadata field : indexObj.getGroupedMetadataFields()) {
                if (SolrIndexerDaemon.getInstance()
                        .getConfiguration()
                        .getMetadataConfigurationManager()
                        .getFieldsToAddToParents()
                        .contains(field.getLabel())) {
                    // Add only to topstruct
                    indexObj.getFieldsToInheritToParents().add(field.getLabel());
                    field.setSkip(true);
                } else if (SolrIndexerDaemon.getInstance()
                        .getConfiguration()
                        .getMetadataConfigurationManager()
                        .getFieldsToAddToParents()
                        .contains("!" + field.getLabel())) {
                    // Add to entire hierarchy
                    indexObj.getFieldsToInheritToParents().add(field.getLabel());
                }
            }

            // If there are fields to inherit up the hierarchy, add this index object to the return list
            if (!indexObj.getFieldsToInheritToParents().isEmpty()) {
                ret.add(indexObj);
            }

            // The following steps must be performed after adding child metadata and marking own metadata for skipping

            // Add grouped metadata as separate documents (must be done after mapping page docs to this docstrct
            // and after adding grouped metadata from child elements)
            addGroupedMetadataDocs(writeStrategy, indexObj, indexObj.getGroupedMetadataFields(), indexObj.getIddoc());

            // Apply field modifications that should happen at the very end
            indexObj.applyFinalModifications();

            // Write to Solr
            logger.debug("Writing child document '{}'...", indexObj.getIddoc());
            writeStrategy.addDoc(SolrSearchIndex.createDocument(indexObj.getLuceneFields()));
        }

        return ret;
    }

    /**
     * Sets DMDID, ID, TYPE and LABEL from the METS document.
     * 
     * @param indexObj {@link IndexObject}
     */
    protected void setSimpleData(IndexObject indexObj) {
        logger.trace("setSimpleData(IndexObject) - start");
        indexObj.setSourceDocFormat(getSourceDocFormat());
        Element structNode = indexObj.getRootStructNode();

        // DMDID
        indexObj.setDmdid(TextHelper.normalizeSequence(structNode.getAttributeValue(SolrConstants.DMDID)));
        logger.trace("DMDID: {}", indexObj.getDmdid());

        // LOGID
        String value = TextHelper.normalizeSequence(structNode.getAttributeValue("ID"));
        if (value != null) {
            indexObj.setLogId(value);
        }
        logger.trace("LOGID: {}", indexObj.getLogId());

        // TYPE
        value = TextHelper.normalizeSequence(structNode.getAttributeValue("TYPE"));
        if (value != null) {
            indexObj.setType(value);
        }
        logger.trace("TYPE: {}", indexObj.getType());

        // LABEL
        value = TextHelper.normalizeSequence(structNode.getAttributeValue("LABEL"));
        if (value != null) {
            // Remove non-sort characters from LABEL, if configured to do so
            if (SolrIndexerDaemon.getInstance().getConfiguration().isLabelCleanup()) {
                value = value.replace("<ns>", "");
                value = value.replace("</ns>", "");
                value = value.replace("<<", "");
                value = value.replace(">>", "");
                value = value.replace("¬", "");
            }
            indexObj.setLabel(value);
        }
        logger.trace("LABEL: {}", indexObj.getLabel());
    }

    /**
     * Finds all physical page URNs for the given IndexObject and adds them to its metadata sequentially as one string. Should only be used with the
     * top docstruct (ISWORK). TODO get from generated pages instead of METS.
     * 
     * @param indexObj The IndexObject to find URNs for.
     */
    private void generatePageUrns(IndexObject indexObj) {
        String query1 = "/mets:mets/mets:structMap[@TYPE='PHYSICAL']/mets:div[@TYPE='physSequence']/mets:div/@CONTENTIDS";
        List<String> physUrnList = xp.evaluateToStringList(query1, null);
        if (physUrnList != null) {
            StringBuilder sbPageUrns = new StringBuilder();
            List<String> imageUrns = new ArrayList<>(physUrnList.size());
            for (String pageUrn : physUrnList) {
                String urn = null;
                if (Utils.isUrn(pageUrn)) {
                    urn = pageUrn.replace("\\\\", "");
                }
                if (StringUtils.isEmpty(urn)) {
                    urn = "NOURN";
                }
                sbPageUrns.append(urn).append(' ');
                imageUrns.add(urn);
            }
            indexObj.setImageUrns(imageUrns);
        }
    }

    /**
     * Retrieves and sets the URN for mets:structMap[@TYPE='LOGICAL'] elements.
     * 
     * @param indexObj
     * @return The URN
     */
    private String setUrn(IndexObject indexObj) {
        String query = "/mets:mets/mets:structMap[@TYPE='LOGICAL']//mets:div[@ID='" + indexObj.getLogId() + "']/@CONTENTIDS";
        String urn = xp.evaluateToAttributeStringValue(query, null);
        if (Utils.isUrn(urn)) {
            indexObj.setUrn(urn);
            indexObj.addToLucene(SolrConstants.URN, urn);
        }

        return urn;
    }

    /**
     * Returns the logical root node.
     * 
     * @param indexObj
     * @return {@link Element} or null
     * 
     */
    protected Element findStructNode(IndexObject indexObj) {
        String query = "";
        if (!indexObj.isVolume()) {
            query = "//mets:mets/mets:structMap[@TYPE='LOGICAL']/mets:div[@DMDID and @ID]";
        } else {
            query = "//mets:mets/mets:structMap[@TYPE='LOGICAL']/*//mets:div[@DMDID and @ID]";
        }
        List<Element> elements = xp.evaluateToElements(query, null);
        if (!elements.isEmpty()) {
            return elements.get(0);
        }

        return null;
    }

    /**
     * Checks whether the METS document represents an anchor.
     * 
     * 
     * @return boolean
     * @throws FatalIndexerException
     */
    @Override
    boolean isAnchor() throws FatalIndexerException {
        String anchorQuery = "/mets:mets/mets:structMap[@TYPE='PHYSICAL']";
        List<Element> anchorList = xp.evaluateToElements(anchorQuery, null);

        return anchorList == null || anchorList.isEmpty();
    }

    /**
     * Checks whether this is a volume of a multivolume work (should be false for monographs and anchors).
     * 
     * @return boolean
     * @should return true if record is volume
     * @should return false if relatedItem not anchor
     */
    @Override
    protected boolean isVolume() {
        String query = SolrIndexerDaemon.getInstance().getConfiguration().getMetsVolumeCheckXPath();
        List<Element> relatedItemList = xp.evaluateToElements(query, null);

        return relatedItemList != null && !relatedItemList.isEmpty();
    }

    /**
     * <p>
     * getMetsCreateDate.
     * </p>
     *
     * @return a {@link java.time.LocalDateTime} object.
     * @should return CREATEDATE value
     * @should return null if date does not exist in METS
     */
    protected ZonedDateTime getMetsCreateDate() {
        String dateString = xp.evaluateToAttributeStringValue("/mets:mets/mets:metsHdr/@CREATEDATE", null);
        return parseCreateDate(dateString);
    }

    /**
     * 
     * @param dateString Date string to parse
     * @return {@link ZonedDateTime} parsed from the given string
     * @should parse iso instant correctly
     * @should parse iso local dateTime correctly
     * @should parse iso offset dateTime correctly
     */
    static ZonedDateTime parseCreateDate(String dateString) {
        if (StringUtils.isEmpty(dateString)) {
            return null;
        }

        try {
            return ZonedDateTime.parse(dateString, DateTools.FORMATTER_ISO8601_DATETIMEINSTANT);
        } catch (DateTimeParseException e) {
            try {
                return LocalDateTime.parse(dateString, DateTools.FORMATTER_ISO8601_LOCALDATETIME).atZone(ZoneId.systemDefault());
            } catch (DateTimeParseException e1) {
                try {
                    return ZonedDateTime.parse(dateString, DateTools.FORMATTER_ISO8601_DATETIMEOFFSET);
                } catch (DateTimeParseException e2) {
                    logger.error(e2.getMessage());
                    return null;
                }
            }
        }
    }

    /**
     * Moves an updated anchor METS file (with an .UPDATED extension) to the indexed METS folder and the previous version to the updated_mets folder
     * without doing any index operations.
     *
     * @param metsFile {@link java.nio.file.Path} z.B.: PPN1234567890.UPDATED
     * @param updatedMetsFolder Updated METS folder for old METS files.
     * @param dataRepository Data repository to which to copy the new file.
     * @throws java.io.IOException in case of errors.
     * @should copy new METS file correctly
     * @should copy old METS file to updated mets folder if file already exists
     * @should remove anti-collision name parts
     */
    public static void anchorSuperupdate(Path metsFile, Path updatedMetsFolder, DataRepository dataRepository) throws IOException {
        logger.debug("Renaming and moving updated anchor...");
        if (metsFile == null) {
            throw new IllegalArgumentException("metsFile may not be null");
        }
        if (updatedMetsFolder == null) {
            throw new IllegalArgumentException("updatedMetsFolder may not be null");
        }
        if (dataRepository == null) {
            throw new IllegalArgumentException("dataRepository may not be null");
        }

        String baseFileName = FilenameUtils.getBaseName(metsFile.getFileName().toString());
        // Remove anti-collision name part
        if (baseFileName.contains("#")) {
            baseFileName = baseFileName.substring(0, baseFileName.indexOf('#'));
        }
        StringBuilder sbNewFilename = new StringBuilder(baseFileName).append(".xml");
        if (!sbNewFilename.isEmpty()) {
            Path indexed = Paths.get(dataRepository.getDir(DataRepository.PARAM_INDEXED_METS).toAbsolutePath().toString(), sbNewFilename.toString());
            try {
                // Java NIO is non-blocking, so copying a file in one call and then deleting it in a second might run into problems.
                // Instead, move the file.
                Files.move(Paths.get(metsFile.toAbsolutePath().toString()), indexed);
            } catch (FileAlreadyExistsException e) {
                // Add a timestamp to the old file nameformatterBasicDateTime
                String oldMetsFilename = new StringBuilder(FilenameUtils.getBaseName(sbNewFilename.toString())).append("_")
                        .append(LocalDateTime.now().format(DateTools.FORMATTER_BASIC_DATETIME))
                        .append(".xml")
                        .toString();
                Path destMetsFilePath = Paths.get(updatedMetsFolder.toAbsolutePath().toString(), oldMetsFilename);
                Files.move(indexed, destMetsFilePath, StandardCopyOption.REPLACE_EXISTING);
                logger.debug("Old anchor file copied to '{}{}{}'.", updatedMetsFolder.toAbsolutePath(), File.separator, oldMetsFilename);
                // Then copy the new file again, overwriting the old
                Files.move(Paths.get(metsFile.toAbsolutePath().toString()), indexed, StandardCopyOption.REPLACE_EXISTING);
            }
            logger.info("New anchor file copied to '{}'.", indexed.toAbsolutePath());
        }
    }

    /**
     * 
     * @return {@link FileFormat}
     */
    protected FileFormat getSourceDocFormat() {
        return FileFormat.METS;
    }

    /**
     * 
     * @param dmdId
     * @return Root path for querying for PI
     */
    protected String getPiRootPath(String dmdId) {
        String ret = XPATH_DMDSEC + dmdId + "']/mets:mdWrap[@MDTYPE='MODS']/";
        logger.debug("preQuery: {}", ret);
        return ret;
    }

    /**
     * <p>
     * getAnchorPi.
     * </p>
     *
     * @return a {@link java.lang.String} object.
     */
    public String getAnchorPi() {
        String query =
                "/mets:mets/mets:dmdSec" + XPATH_ANCHOR_PI_PART;
        List<Element> relatedItemList = xp.evaluateToElements(query, null);
        if (relatedItemList != null && !relatedItemList.isEmpty()) {
            return relatedItemList.get(0).getText();
        }

        return null;
    }

    /**
     * For tests.
     * 
     * @param useFileGroupGlobal the useFileGroupGlobal to set
     */
    void setUseFileGroupGlobal(String useFileGroupGlobal) {
        this.useFileGroupGlobal = useFileGroupGlobal;
    }
}
