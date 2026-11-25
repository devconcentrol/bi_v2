-- T001: run only during an approved deployment, on the intended DW.
-- Connect directly to DatawarehouseDev with implicit transactions disabled.
IF DB_ID(N'DatawarehouseDev') IS NULL OR DB_ID() <> DB_ID(N'DatawarehouseDev')
BEGIN
    RAISERROR ('T001 must run in the selected DatawarehouseDev database.', 16, 1);
    RETURN;
END;
IF @@TRANCOUNT <> 0 OR (@@OPTIONS & 2) = 2
BEGIN
    RAISERROR ('T001 requires a dedicated transaction.', 16, 1);
    RETURN;
END;

SET XACT_ABORT ON;
SET ANSI_PADDING ON;
SET ANSI_WARNINGS ON;

BEGIN TRY
    BEGIN TRANSACTION;

    IF OBJECT_ID(N'dbo.MaterialsDim', N'U') IS NULL
       OR OBJECT_ID(N'dbo.ETLInfo', N'U') IS NULL
        THROW 51002, 'T001 requires dbo.MaterialsDim and dbo.ETLInfo.', 1;

    IF COL_LENGTH(N'dbo.ETLInfo', N'ETL') IS NULL
       OR COL_LENGTH(N'dbo.ETLInfo', N'ProcessDate') IS NULL
        THROW 51003, 'T001 requires ETL and ProcessDate columns in dbo.ETLInfo.', 1;

    IF OBJECT_ID(N'dbo.ContainerDim') IS NOT NULL
        THROW 51004, 'dbo.ContainerDim already exists; review the prior deployment.', 1;

    DECLARE @process varchar(100) = 'process_containers';
    DECLARE @controlCount bigint;
    SELECT @controlCount = COUNT_BIG(*)
    FROM dbo.ETLInfo WITH (UPDLOCK, HOLDLOCK)
    WHERE ETL = @process;

    IF @controlCount > 1
        THROW 51005, 'Duplicate process_containers control rows; resolve before deployment.', 1;

    CREATE TABLE dbo.ContainerDim (
        Code varchar(100) COLLATE Modern_Spanish_CI_AS NOT NULL,
        Description varchar(255) COLLATE Modern_Spanish_CI_AS NULL,
        MaterialId int NOT NULL,
        Capacity decimal(15,4) NULL,
        UnitId varchar(5) COLLATE Modern_Spanish_CI_AS NULL,
        CONSTRAINT ContainerDim_PK PRIMARY KEY (Code),
        CONSTRAINT ContainerDim_MaterialsDim_FK
            FOREIGN KEY (MaterialId) REFERENCES dbo.MaterialsDim (MaterialId)
    );

    IF @controlCount = 0
    BEGIN
        IF ISNULL(COLUMNPROPERTY(
            OBJECT_ID(N'dbo.ETLInfo'), N'ProcessDate', 'AllowsNull'
        ), 0) <> 1
            THROW 51006, 'ETLInfo.ProcessDate cannot record an unrun job as NULL.', 1;

        INSERT INTO dbo.ETLInfo (ETL, ProcessDate) VALUES (@process, NULL);

        IF (SELECT COUNT_BIG(*) FROM dbo.ETLInfo WHERE ETL = @process) <> 1
           OR EXISTS (
               SELECT 1 FROM dbo.ETLInfo
               WHERE ETL = @process AND ProcessDate IS NOT NULL
           )
            THROW 51007, 'T001 could not seed one unrun process_containers row.', 1;
    END;

    COMMIT TRANSACTION;
END TRY
BEGIN CATCH
    IF XACT_STATE() <> 0
        ROLLBACK TRANSACTION;
    THROW;
END CATCH;
