# TICKET: [001] - [ETL Envases para Simulador Tarifas]

## Tipo
[FEATURE]

## Origen
- [ ] Historia de Usuario (Formato: *Como [rol] quiero [acción] para [beneficio]*)
- [ ] Ticket informal de Trello/Jira (copia-pega libre)
- [X] Request no técnico (ej. "El login a veces no anda", "Agregar botón exportar")
- [ ] Bug report de usuario final

## Descripción (Libre)
Necesito un nuevo ETL para leer los datos de la vista de sap ZCON_V_ENVASE. Transformar el campo MATNR en MaterialId y introducir los valores dentro de una tabla nueva en el datawarehouse. La tabla se llamará ContainerDIM. El procedimiento tiene que ser el mismo que en los otros ETL de la carpeta etl/dimension.
La definición de la vista es esta:
CREATE VIEW ZCON_V_ENVASE AS  	
SELECT COD_ENVASE,
       DESCRIPCION,
       CASE
       	WHEN MATNR LIKE '0%' THEN CAST(CAST(MATNR AS BIGINT) AS VARCHAR) 
       	ELSE MATNR
       END	AS MATNR,
       CAPACIDAD,
       MEINS
FROM ZTMM_ENVASES
WHERE MANDT = '500' 
  AND MATNR <> ''	

La definición de la tabla destino es esta:
CREATE TABLE DatawarehouseDev.dbo.ContainerDim (
	Code varchar(100) COLLATE Modern_Spanish_CI_AS NOT NULL,
	Description varchar(255) COLLATE Modern_Spanish_CI_AS NULL,
	MaterialId int NOT NULL,
	Capacity decimal(15,4) NULL,
	UnitId varchar(5) COLLATE Modern_Spanish_CI_AS NULL,
	CONSTRAINT ContainerDim_PK PRIMARY KEY (Code),
	CONSTRAINT ContainerDim_MaterialsDim_FK FOREIGN KEY (MaterialId) REFERENCES DatawarehouseDev.dbo.MaterialsDim(MaterialId)
);