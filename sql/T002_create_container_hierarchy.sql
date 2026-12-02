-- Run in the target data warehouse after dbo.ContainerDim has been created.
IF OBJECT_ID(N'dbo.ContainerHierarchy', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.ContainerHierarchy (
        ContainerCode varchar(100) COLLATE Modern_Spanish_CI_AS NOT NULL,
        ProductHierarchyCode varchar(200) COLLATE Modern_Spanish_CI_AS NOT NULL,
        GammaId int NULL,
        DivisionId int NULL,
        FamilyId int NULL,
        SubFamilyId int NULL,
        CONSTRAINT ContainerHierarchy_PK PRIMARY KEY (ContainerCode, ProductHierarchyCode),
        CONSTRAINT ContainerHierarchy_ContainerDim_FK
            FOREIGN KEY (ContainerCode) REFERENCES dbo.ContainerDim (Code)
    );
END;
