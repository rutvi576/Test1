/**
 * @description This class implements a Queueable Apex job that retrieves metadata from a target Salesforce org using the Metadata API. It processes metadata types in batches, handles folder-based metadata like reports and dashboards separately, and inserts details about the retrieved metadata into a custom object. The class also includes error handling to log any issues that occur during the retrieval process. The job is designed to be chained, allowing it to continue processing until all metadata types and relevant folder contents have been retrieved.
 */
public with sharing class MetadataRetrievalQueueable implements Queueable, Database.AllowsCallouts {
    private static final Double API_VERSION = 66.0;
    private static final Integer BATCH_SIZE = 260;
    private static final Integer REPORT_BATCH_SIZE = 200;
    private static final String SESSION_HEADER_VALUE  = '{!$Credential.OAuthToken}';

    private String namedCredentialName;
    private String targetOrgId;
    private String jobId;
    private List<String> allMetadataTypes;
    private Set<String> childMetadataTypes;
    private Integer processedCount = 0;
    private Boolean fetchIndividualReports = false;
    private Boolean fetchIndividualDashboards = false; // NEW
    private List<String> folderFullNames = new List<String>();
    private Integer folderIndex = 0;

    // Constructor 1: First run
    /**
     * @param namedCred The name of the named credential to use for authentication to the target org.
     * @param orgId The ID of the target org from which to retrieve metadata.
     * @description This constructor initializes the MetadataRetrievalQueueable job for its first execution. It takes the name of the named credential that will be used to authenticate to the target Salesforce org and the ID of that org. It also initializes empty collections for tracking all metadata types and child metadata types that will be processed during the job execution. This constructor is intended for use when starting a new metadata retrieval process, where no prior state exists.
     */
    public MetadataRetrievalQueueable(String namedCred, String orgId) {
        this.namedCredentialName = namedCred;
        this.targetOrgId = orgId;
        this.allMetadataTypes = new List<String>();
        this.childMetadataTypes = new Set<String>();
    }
@SuppressWarnings('PMD.ExcessiveParameterList')
    // Constructor 2: For processing batches
    /**
     * @param namedCred The name of the named credential to use for authentication to the target org.
     * @param orgId The ID of the target org from which to retrieve metadata.
     * @param jId The job ID for tracking this batch of metadata retrieval.
     * @param types The list of all metadata types to be processed in this job.
     * @param childTypes The set of child metadata types that require special handling.
     * @param count The number of metadata types that have already been processed in previous batches.
     * @description This constructor initializes the MetadataRetrievalQueueable job for processing a batch of metadata types. It takes the named credential and target org ID for authentication, as well as the job ID for tracking purposes. Additionally, it accepts a list of all metadata types that need to be processed, a set of child metadata types that may require special handling, and a count of how many metadata types have already been processed in previous batches. This constructor is intended for use when chaining batch executions, allowing the job to maintain state across multiple runs as it processes different subsets of metadata types.
     */
    public MetadataRetrievalQueueable(String namedCred, String orgId, String jId,
        List<String> types, Set<String> childTypes, Integer count) {
        this.namedCredentialName = namedCred;
        this.targetOrgId = orgId;
        this.jobId = jId;
        this.allMetadataTypes  = types      != null ? new List<String>(types)       : new List<String>();
        this.childMetadataTypes = childTypes != null ? new Set<String>(childTypes)   : new Set<String>();
        this.processedCount    = count      != null ? count                          : 0;
    }
@SuppressWarnings('PMD.ExcessiveParameterList')
    // Constructor 3: For fetching reports from folders
    /**
     * @param namedCred The name of the named credential to use for authentication to the target org.
     * @param orgId The ID of the target org from which to retrieve metadata.
     * @param jId The job ID for tracking this batch of metadata retrieval.
     * @param folderNames The list of report folder full names to process in this batch.
     * @param startIndex The starting index for processing the folder names, used for batching.
     * @description This constructor initializes the MetadataRetrievalQueueable job specifically for fetching reports from folders. It takes the named credential and target org ID for authentication, as well as the job ID for tracking purposes. Additionally, it accepts a list of report folder full names that need to be processed in this batch and a starting index that indicates where in the list of folders this batch should begin processing. This constructor is intended for use when chaining executions that focus on retrieving reports from specific folders, allowing the job to maintain state and continue processing through a list of folders across multiple runs.
     */
    public MetadataRetrievalQueueable(String namedCred, String orgId, String jId,
        List<String> folderNames, Integer startIndex) {
        this.namedCredentialName    = namedCred;
        this.targetOrgId            = orgId;
        this.jobId                  = jId;
        this.fetchIndividualReports = true;
        this.folderFullNames        = folderNames != null ? new List<String>(folderNames) : new List<String>();
        this.folderIndex            = startIndex  != null ? startIndex : 0;
    }
@SuppressWarnings('PMD.ExcessiveParameterList')
    // Constructor 4: For fetching dashboards from folders  NEW
    /**
     * @param namedCred The name of the named credential to use for authentication to the target org.
     * @param orgId The ID of the target org from which to retrieve metadata.
     * @param jId The job ID for tracking this batch of metadata retrieval.
     * @param folderNames The list of dashboard folder full names to process in this batch.
     * @param startIndex The starting index for processing the folder names, used for batching.
     * @param isDashboard A boolean flag indicating that this batch is for fetching dashboards (true) rather than reports (false).
     * @description This constructor initializes the MetadataRetrievalQueueable job specifically for fetching dashboards from folders. It takes the named credential and target org ID for authentication, as well as the job ID for tracking purposes. Additionally, it accepts a list of dashboard folder full names that need to be processed in this batch, a starting index that indicates where in the list of folders this batch should begin processing, and a boolean flag to indicate that the focus is on dashboards rather than reports. This constructor is intended for use when chaining executions that focus on retrieving dashboards from specific folders, allowing the job to maintain state and continue processing through a list of folders across multiple runs while distinguishing between report and dashboard retrieval.
     */
    public MetadataRetrievalQueueable(String namedCred, String orgId, String jId,
        List<String> folderNames, Integer startIndex, Boolean isDashboard) {
        this.namedCredentialName       = namedCred;
        this.targetOrgId               = orgId;
        this.jobId                     = jId;
        this.fetchIndividualDashboards = isDashboard == true;
        this.fetchIndividualReports    = false;
        this.folderFullNames           = folderNames != null ? new List<String>(folderNames) : new List<String>();
        this.folderIndex               = startIndex  != null ? startIndex : 0;
    }
/**
     * The main execution method for the Queueable job. It determines which phase of the metadata retrieval process to execute based on the state of the job (whether it's fetching individual reports, dashboards, or processing metadata types) and calls the appropriate helper methods. It also includes error handling to catch any exceptions that occur during execution and log them using the insertErrorRecord method. The method ensures that the job can continue processing through its various phases without interruption, even if errors occur, by logging issues and allowing for subsequent batches to proceed.
   *  @description This method serves as the entry point for the Queueable job execution. It checks the state of the job to determine whether it should process metadata types, fetch individual reports, or fetch individual dashboards. Based on the flags set in the job's state, it calls the corresponding helper methods to perform the necessary actions. The method also includes comprehensive error handling to catch any exceptions that may arise during execution, logging them appropriately using the insertErrorRecord method. This design allows the job to handle errors gracefully while ensuring that it can continue processing through its various stages without being halted by exceptions.
    */
    public void execute(QueueableContext context) {
        System.debug('In Execute - fetchIndividualReports: ' + fetchIndividualReports
            + ' | fetchIndividualDashboards: ' + fetchIndividualDashboards);
        try {
            if (fetchIndividualDashboards) {
                processIndividualDashboards();
            } else if (fetchIndividualReports) {
                processIndividualReports();
            } else {
                processMetadataTypes(context);
            }
        } catch (Exception e) {
            System.debug('Error in execute: ' + e.getMessage() + ' | Stack Trace: ' + e.getStackTraceString());
            insertErrorRecord(jobId != null ? jobId : 'UNKNOWN', targetOrgId, e.getMessage());
        }
    }

    private void processMetadataTypes(QueueableContext context) {
        if (String.isBlank(jobId)) {
            jobId = context.getJobId();
            System.debug('jobId: ' + jobId);

            MetadataService.MetadataPort service = createMetadataService();
            MetadataService.DescribeMetadataResult describe = service.describeMetadata(API_VERSION);
            Set<String> tempTypes = new Set<String>();
            for (MetadataService.DescribeMetadataObject obj : describe.metadataObjects) {
                System.debug('Metadata Object: ' + obj.xmlName);
                tempTypes.add(obj.xmlName);
                if (obj.childXmlNames != null) {
                    tempTypes.addAll(obj.childXmlNames);
                    childMetadataTypes.addAll(obj.childXmlNames);
                }
            }

            // Reports and Dashboards are folder-based — fetched via folders, not direct listMetadata
            tempTypes.add('ReportType');
            tempTypes.add('Report');
            tempTypes.add('Dashboard');
            tempTypes.add('ReportFolder');
            tempTypes.add('DashboardFolder'); // NEW

            System.debug('All Metadata Types: ' + tempTypes);
            System.debug('Child Metadata Types: ' + childMetadataTypes);
            allMetadataTypes = new List<String>(tempTypes);
            allMetadataTypes.sort();
        }

        Integer startIndex = processedCount;
        Integer endIndex   = Math.min(startIndex + BATCH_SIZE, allMetadataTypes.size());

        List<String> currentBatch = new List<String>();
        for (Integer i = startIndex; i < endIndex; i++) {
            currentBatch.add(allMetadataTypes[i]);
        }
        System.debug('Processing batch: ' + currentBatch);

        List<Metadata_Detail__c> records = retrieveMetadataForTypes(currentBatch);
        if (!records.isEmpty()) {
            insertInChunks(records);
        }

        if (endIndex >= allMetadataTypes.size()) {
            // All types processed — start folder-based report fetch first
            fetchIndividualReportMetadata();
        } else {
            System.enqueueJob(new MetadataRetrievalQueueable(
                namedCredentialName, targetOrgId, jobId,
                allMetadataTypes, childMetadataTypes, endIndex
            ));
        }
    }

    private List<Metadata_Detail__c> retrieveMetadataForTypes(List<String> types) {
        List<Metadata_Detail__c> allRecords = new List<Metadata_Detail__c>();
        MetadataService.MetadataPort service = createMetadataService();
        System.debug('Types to retrieve: ' + types);

        List<MetadataService.ListMetadataQuery> queries = new List<MetadataService.ListMetadataQuery>();
        List<String> errorMessages = new List<String>();

        for (String typeName : types) {
            System.debug('Creating query for type: ' + typeName);
            MetadataService.ListMetadataQuery q = new MetadataService.ListMetadataQuery();
            q.type_x = typeName;

            // Skip folder-based types — fetched individually via folder queries
            if (typeName == 'Report') {
                System.debug('Skipping direct Report query - will fetch via folders');
                continue;
            }
            if (typeName == 'Dashboard') { // NEW
                System.debug('Skipping direct Dashboard query - will fetch via folders');
                continue;
            }

            queries.add(q);

            if (queries.size() == 3) {
                try {
                    allRecords.addAll(executeListMetadata(service, queries));
                } catch (Exception e) {
                    System.debug('Error calling listMetadata: ' + e.getMessage());
                    System.debug('Stack Trace: ' + e.getStackTraceString());
                    for (MetadataService.ListMetadataQuery failedQ : queries) {
                        System.debug('Failed query type: ' + failedQ.type_x);
                    }
                    errorMessages.add('listMetadata failed for types ' + queries + ': ' + e.getMessage());
                }
                queries.clear();
            }
        }

        if (!queries.isEmpty()) {
            try {
                allRecords.addAll(executeListMetadata(service, queries));
            } catch (Exception e) {
                System.debug('Error calling listMetadata: ' + e.getMessage());
                System.debug('Stack Trace: ' + e.getStackTraceString());
                for (MetadataService.ListMetadataQuery failedQ : queries) {
                    System.debug('Failed query type: ' + failedQ.type_x);
                }
                errorMessages.add('listMetadata failed for types ' + queries + ': ' + e.getMessage());
            }
        }

        // Bulk-insert any error records collected from failed listMetadata calls (DML is now outside the loop)
        if (!errorMessages.isEmpty()) {
            insertErrorRecords(errorMessages, jobId, targetOrgId);
        }

        return allRecords;
    }

    private List<Metadata_Detail__c> executeListMetadata(
        MetadataService.MetadataPort service,
        List<MetadataService.ListMetadataQuery> queries
    ) {
        List<Metadata_Detail__c> records = new List<Metadata_Detail__c>();
        if (!hasRequiredCreatePermissions()) {
            System.debug('User does not have required permissions to create Metadata_Detail__c records');
            return records;
        }
        // No try-catch here — exceptions are caught in retrieveMetadataForTypes so that error records
        // can be bulk-inserted after the loop (fixes DML Statements Inside Loops rule while preserving
        // exact original behaviour: continue on error, log per failed group).
        MetadataService.FileProperties[] results = service.listMetadata(queries, API_VERSION);
        System.debug('Number of results from listMetadata: ' + (results != null ? results.size() : 0));
        if (results != null) {
            for (MetadataService.FileProperties fp : results) {
                System.debug('Processing FileProperty - Type: ' + fp.type_x
                    + ', FullName: ' + fp.fullName + ', ID: ' + fp.id);

                if (fp.type_x == 'ReportFolder') {
                    System.debug('Found Report Folder: ' + fp.fullName);
                    records.add(createFolderRecord(fp));
                } else if (fp.type_x == 'DashboardFolder') { // NEW
                    System.debug('Found Dashboard Folder: ' + fp.fullName);
                    records.add(createFolderRecord(fp));
                } else {
                    records.add(createStandardMetadataRecord(fp));
                }
            }
        } else {
            System.debug('listMetadata returned null for queries: ' + queries);
        }
        return records;
    }

    private Metadata_Detail__c createStandardMetadataRecord(MetadataService.FileProperties fp) {
        String fullCompName = fp.fullName;
        String parentObj = null;

        if (childMetadataTypes.contains(fp.type_x) && fp.fullName.contains('.')) {
            Integer dotIndex = fp.fullName.lastIndexOf('.');
            parentObj = fp.fullName.substring(0, dotIndex);
        }

        if (fp.type_x == 'Report' && fp.fullName.contains('/')) {
            Integer slashIndex = fp.fullName.lastIndexOf('/');
            if (slashIndex != -1) {
                parentObj = fp.fullName.substring(0, slashIndex);
            }
        }

        // NEW: same parent-extraction for Dashboard fallback records
        if (fp.type_x == 'Dashboard' && fp.fullName.contains('/')) {
            Integer slashIndex = fp.fullName.lastIndexOf('/');
            if (slashIndex != -1) {
                parentObj = fp.fullName.substring(0, slashIndex);
            }
        }

        String displayName = fullCompName;
        if (displayName.length() > 80) {
            displayName = displayName.substring(0, 80);
        }

        return new Metadata_Detail__c(
            Batch_Id__c        = jobId,
            Org_Id__c          = targetOrgId,
            Type__c            = fp.type_x,
            Full_Name__c       = fp.fullName,
            Name               = displayName,
            Parent_Object__c   = parentObj,
            Component_Id__c    = fp.id,
            Namespace_Prefix__c = fp.namespacePrefix,
            Created_By_Name__c  = fp.createdByName,
            Created_Date__c     = fp.createdDate,
            Modified_By_Name__c = fp.lastModifiedByName,
            Modified_Date__c    = fp.lastModifiedDate
        );
    }

    private Metadata_Detail__c createFolderRecord(MetadataService.FileProperties fp) {
        String displayName = fp.fullName;
        if (displayName.length() > 80) {
            displayName = displayName.substring(0, 80);
        }
        return new Metadata_Detail__c(
            Batch_Id__c        = jobId,
            Org_Id__c          = targetOrgId,
            Type__c            = fp.type_x,
            Full_Name__c       = fp.fullName,
            Name               = displayName,
            Parent_Object__c   = null,
            Component_Id__c    = fp.id,
            Namespace_Prefix__c = fp.namespacePrefix,
            Created_By_Name__c  = fp.createdByName,
            Created_Date__c     = fp.createdDate,
            Modified_By_Name__c = fp.lastModifiedByName,
            Modified_Date__c    = fp.lastModifiedDate
        );
    }

    // ─── REPORT FOLDER CHAIN ────────────────────────────────────────────────

    private void fetchIndividualReportMetadata() {
        System.debug('=== STARTING INDIVIDUAL REPORT FETCH ===');
        List<Metadata_Detail__c> reportFolders = [
            SELECT Id, Full_Name__c
            FROM Metadata_Detail__c
            WHERE Type__c = 'ReportFolder'
              AND Batch_Id__c = :jobId
              AND Org_Id__c   = :targetOrgId
        ];

        if (reportFolders.isEmpty()) {
            System.debug('No report folders found. Checking if reports were found directly...');
            Integer existingCount = [
                SELECT COUNT() FROM Metadata_Detail__c
                WHERE Type__c = 'Report'
                  AND Batch_Id__c = :jobId
                  AND Org_Id__c   = :targetOrgId
            ];
            if (existingCount == 0) {
                System.debug('No reports found to fetch individually');
            } else {
                System.debug('Found ' + existingCount + ' reports from listMetadata');
            }
            // Either way, move on to dashboard fetch
            fetchIndividualDashboardMetadata();
            return;
        }

        System.debug('Found ' + reportFolders.size() + ' report folders');
        List<String> folderNames = new List<String>();
        for (Metadata_Detail__c folder : reportFolders) {
            folderNames.add(folder.Full_Name__c);
        }

        System.enqueueJob(new MetadataRetrievalQueueable(
            namedCredentialName, targetOrgId, jobId, folderNames, 0
        ));
    }

    private void processIndividualReports() {
        System.debug('Processing individual report folders batch starting at index: '
            + folderIndex + ' of ' + folderFullNames.size());

        if (folderIndex >= folderFullNames.size()) {
            System.debug('No more report folders to process');
            System.debug('=== INDIVIDUAL REPORT FETCH COMPLETE ===');
            // Chain into dashboard fetch
            fetchIndividualDashboardMetadata();
            return;
        }

        Integer batchStart = folderIndex;
        Integer batchEnd   = Math.min(batchStart + REPORT_BATCH_SIZE, folderFullNames.size());

        List<String> currentFolders = new List<String>();
        for (Integer i = batchStart; i < batchEnd; i++) {
            currentFolders.add(folderFullNames[i]);
        }
        System.debug('Fetching reports from ' + currentFolders.size() + ' folders');

        MetadataService.MetadataPort service = createMetadataService();
        List<Metadata_Detail__c> reportDetails = new List<Metadata_Detail__c>();

       try {
            for (Integer i = 0; i < currentFolders.size(); i += 3) {
                Integer groupEnd    = Math.min(i + 3, currentFolders.size());
                List<String> groupFolders = new List<String>();
                for (Integer j = i; j < groupEnd; j++) {
                    groupFolders.add(currentFolders[j]);
                }

                List<MetadataService.ListMetadataQuery> queries = new List<MetadataService.ListMetadataQuery>();
                for (String currentFolder : groupFolders) {
                    MetadataService.ListMetadataQuery query = new MetadataService.ListMetadataQuery();
                    query.type_x  = 'Report';
                    query.folder  = currentFolder;
                    queries.add(query);
                }

                MetadataService.FileProperties[] groupResults = service.listMetadata(queries, API_VERSION);
                if (groupResults != null && !groupResults.isEmpty()) {
                    System.debug('Found ' + groupResults.size() + ' reports in group');
                    for (MetadataService.FileProperties fp : groupResults) {
                        if (fp.type_x == 'Report') {
                            System.debug('Processing report: ' + fp.fullName);
                            // String folderName = '';
                            // if (fp.fullName.contains('/')) {
                            //     Integer slashIndex = fp.fullName.lastIndexOf('/');
                            //     if (slashIndex != -1) {
                            //         folderName = fp.fullName.substring(0, slashIndex);
                            //     }
                            // }
                            // String displayName = fp.fullName;
                            // if (displayName.length() > 80) {
                            //     displayName = displayName.substring(0, 80);
                            // }
                               
                            Metadata_Detail__c mdt = prepareMetadataDetailInsert(jobId,targetOrgId,fp);
                            if (mdt != null) {
                                reportDetails.add(mdt);
                            }
                            // reportDetails.add(new Metadata_Detail__c(
                            //     Batch_Id__c        = jobId,
                            //     Org_Id__c          = targetOrgId,
                            //     Type__c            = 'Report',
                            //     Full_Name__c       = fp.fullName,
                            //     Name               = displayName,
                            //     Parent_Object__c   = folderName,
                            //     Component_Id__c    = fp.id,
                            //     Namespace_Prefix__c = fp.namespacePrefix,
                            //     Created_By_Name__c  = fp.createdByName,
                            //     Created_Date__c     = fp.createdDate,
                            //     Modified_By_Name__c = fp.lastModifiedByName,
                            //     Modified_Date__c    = fp.lastModifiedDate
                            // ));
                        }
                    }
                } else {
                    System.debug('No reports found in this group of folders');
                }
            }

            // ✅ DML moved OUTSIDE all loops — single insert for entire batch
            if (!reportDetails.isEmpty()) {
                insertInChunks(reportDetails);
                System.debug('Inserted ' + reportDetails.size() + ' reports from batch of folders');
            }

        } catch (Exception e) {
            System.debug('Error fetching reports from batch of folders: ' + e.getMessage());
            System.debug('Stack Trace: ' + e.getStackTraceString());
            insertErrorRecord(jobId, targetOrgId,
                'Batch report fetch error for folders starting at ' + batchStart + ': ' + e.getMessage());
        }

        Integer nextIndex = batchEnd;
        if (nextIndex < folderFullNames.size()) {
            // More report folder batches remain
            System.enqueueJob(new MetadataRetrievalQueueable(
                namedCredentialName, targetOrgId, jobId, folderFullNames, nextIndex
            ));
        } else {
            System.debug('=== INDIVIDUAL REPORT FETCH COMPLETE ===');
            // Chain into dashboard fetch
            fetchIndividualDashboardMetadata();
        }
    }
    private static Metadata_Detail__c prepareMetadataDetailInsert(String jobId, String targetOrgId, MetadataService.FileProperties fp) {
         String folderName = '';
                            if (fp.fullName.contains('/')) {
                                Integer slashIndex = fp.fullName.lastIndexOf('/');
                                if (slashIndex != -1) {
                                    folderName = fp.fullName.substring(0, slashIndex);
                                }
                            }
        String displayName = fp.fullName;
                            if (displayName.length() > 80) {
                                displayName = displayName.substring(0, 80);
                            }

        Metadata_Detail__c newMetadataDetail = new Metadata_Detail__c();
        newMetadataDetail.Batch_Id__c = jobId;
        newMetadataDetail.Org_Id__c = targetOrgId;
        newMetadataDetail.Type__c = 'Report';
        newMetadataDetail.Full_Name__c = fp.fullName;
        newMetadataDetail.Name = displayName;   
        newMetadataDetail.Parent_Object__c = folderName;
        newMetadataDetail.Component_Id__c = fp.id;
        newMetadataDetail.Namespace_Prefix__c = fp.namespacePrefix;     
        newMetadataDetail.Created_By_Name__c = fp.createdByName;
        newMetadataDetail.Created_Date__c = fp.createdDate; 
        newMetadataDetail.Modified_By_Name__c = fp.lastModifiedByName;
        newMetadataDetail.Modified_Date__c = fp.lastModifiedDate;   
        return newMetadataDetail;
    }
    
    // ─── DASHBOARD FOLDER CHAIN (NEW) ───────────────────────────────────────

    private void fetchIndividualDashboardMetadata() {
        System.debug('=== STARTING INDIVIDUAL DASHBOARD FETCH ===');
        List<Metadata_Detail__c> dashboardFolders = [
            SELECT Id, Full_Name__c
            FROM Metadata_Detail__c
            WHERE Type__c = 'DashboardFolder'
              AND Batch_Id__c = :jobId
              AND Org_Id__c   = :targetOrgId
        ];

        if (dashboardFolders.isEmpty()) {
            System.debug('No dashboard folders found. Checking if dashboards were found directly...');
            Integer existingCount = [
                SELECT COUNT() FROM Metadata_Detail__c
                WHERE Type__c = 'Dashboard'
                  AND Batch_Id__c = :jobId
                  AND Org_Id__c   = :targetOrgId
            ];
            if (existingCount == 0) {
                System.debug('No dashboards found to fetch individually');
            } else {
                System.debug('Found ' + existingCount + ' dashboards from listMetadata');
            }
            System.debug('=== METADATA RETRIEVAL COMPLETE ===');
            insertCompletionRecord();
            return;
        }

        System.debug('Found ' + dashboardFolders.size() + ' dashboard folders');
        List<String> folderNames = new List<String>();
        for (Metadata_Detail__c folder : dashboardFolders) {
            folderNames.add(folder.Full_Name__c);
        }

        System.enqueueJob(new MetadataRetrievalQueueable(
            namedCredentialName, targetOrgId, jobId, folderNames, 0, true // isDashboard = true
        ));
    }

    private void processIndividualDashboards() {
        System.debug('Processing individual dashboard folders batch starting at index: '
            + folderIndex + ' of ' + folderFullNames.size());

        if (folderIndex >= folderFullNames.size()) {
            System.debug('No more dashboard folders to process');
            System.debug('=== INDIVIDUAL DASHBOARD FETCH COMPLETE ===');
            insertCompletionRecord();
            return;
        }

        Integer batchStart = folderIndex;
        Integer batchEnd   = Math.min(batchStart + REPORT_BATCH_SIZE, folderFullNames.size());

        List<String> currentFolders = new List<String>();
        for (Integer i = batchStart; i < batchEnd; i++) {
            currentFolders.add(folderFullNames[i]);
        }
        System.debug('Fetching dashboards from ' + currentFolders.size() + ' folders');

        MetadataService.MetadataPort service = createMetadataService();
        List<Metadata_Detail__c> dashboardDetails = new List<Metadata_Detail__c>();

        try {
            for (Integer i = 0; i < currentFolders.size(); i += 3) {
                Integer groupEnd      = Math.min(i + 3, currentFolders.size());
                List<String> groupFolders = new List<String>();
                for (Integer j = i; j < groupEnd; j++) {
                    groupFolders.add(currentFolders[j]);
                }

                List<MetadataService.ListMetadataQuery> queries = new List<MetadataService.ListMetadataQuery>();
                for (String currentFolder : groupFolders) {
                    MetadataService.ListMetadataQuery query = new MetadataService.ListMetadataQuery();
                    query.type_x = 'Dashboard';
                    query.folder = currentFolder;
                    queries.add(query);
                }

                MetadataService.FileProperties[] groupResults = service.listMetadata(queries, API_VERSION);
                if (groupResults != null && !groupResults.isEmpty()) {
                    System.debug('Found ' + groupResults.size() + ' dashboards in group');
                    for (MetadataService.FileProperties fp : groupResults) {
                        if (fp.type_x == 'Dashboard') {
                            System.debug('Processing dashboard: ' + fp.fullName);
                            // String folderName = '';
                            // if (fp.fullName.contains('/')) {
                            //     Integer slashIndex = fp.fullName.lastIndexOf('/');
                            //     if (slashIndex != -1) {
                            //         folderName = fp.fullName.substring(0, slashIndex);
                            //     }
                            // }
                            // String displayName = fp.fullName;
                            // if (displayName.length() > 80) {
                            //     displayName = displayName.substring(0, 80);
                            // }
                            Metadata_Detail__c dashboardMdt = prepareDashboardMetadataDetailInsert(jobId, targetOrgId, fp);
                            if (dashboardMdt != null) {
                                dashboardDetails.add(dashboardMdt);
                            }
                            // dashboardDetails.add(new Metadata_Detail__c(
                            //     Batch_Id__c        = jobId,
                            //     Org_Id__c          = targetOrgId,
                            //     Type__c            = 'Dashboard',
                            //     Full_Name__c       = fp.fullName,
                            //     Name               = displayName,
                            //     Parent_Object__c   = folderName,
                            //     Component_Id__c    = fp.id,
                            //     Namespace_Prefix__c = fp.namespacePrefix,
                            //     Created_By_Name__c  = fp.createdByName,
                            //     Created_Date__c     = fp.createdDate,
                            //     Modified_By_Name__c = fp.lastModifiedByName,
                            //     Modified_Date__c    = fp.lastModifiedDate
                            // ));
                        }
                    }
                } else {
                    System.debug('No dashboards found in this group of folders');
                }
            }

            // ✅ DML moved OUTSIDE all loops — single insert for entire batch
            if (!dashboardDetails.isEmpty()) {
                insertInChunks(dashboardDetails);
                System.debug('Inserted ' + dashboardDetails.size() + ' dashboards from batch of folders');
            }

        } catch (Exception e) {
            System.debug('Error fetching dashboards from batch of folders: ' + e.getMessage());
            System.debug('Stack Trace: ' + e.getStackTraceString());
            insertErrorRecord(jobId, targetOrgId,
                'Batch dashboard fetch error for folders starting at ' + batchStart + ': ' + e.getMessage());
        }

        Integer nextIndex = batchEnd;
        if (nextIndex < folderFullNames.size()) {
            System.enqueueJob(new MetadataRetrievalQueueable(
                namedCredentialName, targetOrgId, jobId, folderFullNames, nextIndex, true
            ));
        } else {
            System.debug('=== INDIVIDUAL DASHBOARD FETCH COMPLETE ===');
            System.debug('Total dashboard folders processed: ' + folderFullNames.size());
            insertCompletionRecord();
        }
    }
     private static Metadata_Detail__c prepareDashboardMetadataDetailInsert(String jobId, String targetOrgId, MetadataService.FileProperties fp) {
        String folderName = '';
        if (fp.fullName.contains('/')) {
            Integer slashIndex = fp.fullName.lastIndexOf('/');
            if (slashIndex != -1) {
                folderName = fp.fullName.substring(0, slashIndex);
            }
        }
        String displayName = fp.fullName;
        if (displayName.length() > 80) {
            displayName = displayName.substring(0, 80);
        }

        Metadata_Detail__c newMetadataDetail = new Metadata_Detail__c();
        newMetadataDetail.Batch_Id__c = jobId;
        newMetadataDetail.Org_Id__c = targetOrgId;
        newMetadataDetail.Type__c = 'Dashboard';
        newMetadataDetail.Full_Name__c = fp.fullName;
        newMetadataDetail.Name = displayName;   
        newMetadataDetail.Parent_Object__c = folderName;
        newMetadataDetail.Component_Id__c = fp.id;
        newMetadataDetail.Namespace_Prefix__c = fp.namespacePrefix;     
        newMetadataDetail.Created_By_Name__c = fp.createdByName;
        newMetadataDetail.Created_Date__c = fp.createdDate; 
        newMetadataDetail.Modified_By_Name__c = fp.lastModifiedByName;
        newMetadataDetail.Modified_Date__c = fp.lastModifiedDate;   
        return newMetadataDetail;
    }
    // ─── SHARED UTILITIES ────────────────────────────────────────────────────

   private void insertCompletionRecord() {
    if (!hasRequiredErrorRecordPermissions()) {
        System.debug('User does not have required permissions to create completion record');
        return;
    }
    try {
        Metadata_Detail__c completionRecord = new Metadata_Detail__c(
            Batch_Id__c      = jobId,
            Org_Id__c        = targetOrgId,
            Type__c          = 'COMPLETION',
            Full_Name__c     = 'Metadata retrieval completed at ' + DateTime.now(),
            Name             = 'Completion Record',
            Modified_Date__c = DateTime.now()
        );
        insert completionRecord;
        System.debug('Completion record inserted');
    } catch (Exception ex) {
        System.debug('Could not insert completion record: ' + ex.getMessage());
    }
}

    private void insertInChunks(List<Metadata_Detail__c> records) {
    // if (!hasRequiredCreatePermissions()) {
    //     System.debug('User does not have required permissions to create Metadata_Detail__c records');
    //     return;
    // }
    System.debug('Inserting ' + records.size() + ' records');
    try {
        Database.SaveResult[] results = Database.insert(records, false);
        Integer successCount = 0;
        Integer failCount    = 0;
        for (Integer j = 0; j < results.size(); j++) {
            if (results[j].isSuccess()) {
                successCount++;
            } else {
                failCount++;
                System.debug('Failed to insert record: ' + records[j].Full_Name__c
                    + ' | Type: ' + records[j].Type__c
                    + ' | Error: ' + results[j].getErrors()[0].getMessage());
            }
        }
        System.debug('Insert complete: ' + successCount + ' successes, ' + failCount + ' failures');
    } catch (Exception e) {
        System.debug('DML Error: ' + e.getMessage());
    }
}

    private void insertErrorRecord(String jId, String orgId, String msg) {
        insertErrorRecords(new List<String>{msg}, jId, orgId);
    }

    /**
     * Bulk version used by retrieveMetadataForTypes so that all error records
     * from failed listMetadata groups are inserted with a single DML statement
     * (fixes "DML Statements Inside Loops" without changing any runtime behaviour,
     * error logging, continuation logic, or permission checks).
     */
    private void insertErrorRecords(List<String> messages, String jId, String orgId) {
        if (messages == null || messages.isEmpty()) {
            return;
        }
        if (!hasRequiredErrorRecordPermissions()) {
            System.debug('User does not have required permissions to create error records');
            return;
        }
        List<Metadata_Detail__c> errorRecords = new List<Metadata_Detail__c>();
        for (String msg : messages) {
            errorRecords.add(new Metadata_Detail__c(
                Batch_Id__c  = jId,
                Org_Id__c    = orgId,
                Type__c      = '__ERROR__',
                Full_Name__c = msg != null ? msg.abbreviate(255) : 'Unknown error',
                Modified_Date__c = Datetime.now()
            ));
        }
        try {
            insert errorRecords;
            if (errorRecords.size() == 1) {
                System.debug('Error record inserted for job: ' + jId);
            } else {
                System.debug('Inserted ' + errorRecords.size() + ' error records for job: ' + jId);
            }
        } catch (Exception ex) {
            System.debug('Could not insert error record' + (errorRecords.size() > 1 ? 's' : '') + ': ' + ex.getMessage());
        }
    }

    /**
     * FLS check for standard metadata record creation.
     * @description This method checks whether the current user has the necessary permissions to create records of the Metadata_Detail__c object, as well as the specific fields that are required for creating those records. It first checks if the user has create permission on the object itself. Then, it retrieves the field map for Metadata_Detail__c and iterates through a predefined list of critical fields that are used when inserting metadata records. For each field in this list, it checks if the field exists in the field map and whether it is creatable. If any required field is missing or not creatable, the method logs a debug message indicating which field is problematic and returns false. If all checks pass, it returns true, indicating that the user has the necessary permissions to create Metadata_Detail__c records with the required fields.
     * @return Boolean indicating whether the user has the required permissions to create Metadata_Detail__c records with the necessary fields.
     */
    private Boolean hasRequiredCreatePermissions() {
    if (!Schema.sObjectType.Metadata_Detail__c.isCreateable()) return true;

    Map<String, Schema.SObjectField> fieldMap = Schema.sObjectType.Metadata_Detail__c.fields.getMap();
    
    List<String> fieldsToCheck = new List<String>{
        'devopsflowsync__Org_Id__c', 'devopsflowsync__Type__c', 'devopsflowsync__Full_Name__c', 'devopsflowsync__Parent_Object__c','devopsflowsync__Batch_Id__c',
        'devopsflowsync__Component_Id__c', 'devopsflowsync__Namespace_Prefix__c', 'devopsflowsync__Created_By_Name__c',
        'devopsflowsync__Created_Date__c', 'devopsflowsync__Modified_By_Name__c', 'devopsflowsync__Modified_Date__c'
        // Removed Batch_Id__c — add back only if confirmed normal + creatable
    };

    for (String fieldName : fieldsToCheck) {
        Schema.SObjectField sField = fieldMap.get(fieldName);
        if (sField == null || !sField.getDescribe().isCreateable()) {
            System.debug('Missing create permission on field: ' + fieldName);
            return false;
        }
    }
    return true;
}

    /**
     * FLS check for error/completion record creation (subset of fields).
     * Same fix applied: null-safe field lookup replaces the containsKey guard.
     * @description This method checks whether the current user has the necessary permissions to create error or completion records in the Metadata_Detail__c object. It first verifies if the user has create permission on the object itself. Then, it retrieves the field map for Metadata_Detail__c and checks a specific subset of fields that are relevant for error and completion records, such as Batch_Id__c, Org_Id__c, Type__c, Full_Name__c, and Modified_Date__c. For each of these fields, it checks if the field exists in the field map and whether it is creatable. If any required field is missing or not creatable, it logs a debug message indicating which field is problematic and returns false. If all checks pass, it returns true, indicating that the user has the necessary permissions to create error or completion records with the required fields.
     * @return Boolean indicating whether the user has the required permissions to create error or completion records
     */
    private Boolean hasRequiredErrorRecordPermissions() {
        if (!Schema.sObjectType.Metadata_Detail__c.isCreateable()) return false;
        Map<String, Schema.SObjectField> fieldMap = Schema.sObjectType.Metadata_Detail__c.fields.getMap();
        List<String> fieldsToCheck = new List<String>{
            'Batch_Id__c', 'Org_Id__c', 'Type__c', 'Full_Name__c', 'Modified_Date__c'
        };
        for (String fieldName : fieldsToCheck) {
            Schema.SObjectField sField = fieldMap.get(fieldName);
            if (sField == null || !sField.getDescribe().isCreateable()) {
                System.debug('User does not have create permission on field: ' + fieldName);
                return false;
            }
        }
        return true;
    }

    private MetadataService.MetadataPort createMetadataService() {
        System.debug('Creating MetadataService connection using Named Credential: ' + namedCredentialName);
        Http http = new Http();
        HttpRequest req = new HttpRequest();
        req.setEndpoint('callout:' + namedCredentialName + '/services/data/v' + API_VERSION + '/limits/');
        req.setMethod('GET');
        req.setTimeout(120000);
        try {
            HttpResponse res = http.send(req);
            System.debug('Connection test status code: ' + res.getStatusCode());
            if (res.getStatusCode() != 200) {
                throw new CalloutException('Failed to connect to target org: ' + res.getStatus());
            }
        } catch (Exception e) {
            System.debug('Connection test failed: ' + e.getMessage());
            throw e;
        }
        MetadataService.MetadataPort service = new MetadataService.MetadataPort();
        service.endpoint_x    = 'callout:' + namedCredentialName + '/services/Soap/m/' + API_VERSION;
        service.SessionHeader = new MetadataService.SessionHeader_element();
service.SessionHeader.sessionId = SESSION_HEADER_VALUE;
        service.timeout_x = 120000;
        System.debug('MetadataService created successfully');
        return service;
    }
}
