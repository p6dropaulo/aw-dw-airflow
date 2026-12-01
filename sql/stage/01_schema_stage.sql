CREATE TABLE IF NOT EXISTS product (
    productid              INT,
    name                   VARCHAR(100),
    productnumber          VARCHAR(25),
    color                  VARCHAR(15),
    productsubcategoryid   INT,
    modifieddate           TIMESTAMP,
    dt_extracao            TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS product_subcategory (
    productsubcategoryid   INT,
    productcategoryid      INT,
    name                   VARCHAR(50),
    modifieddate           TIMESTAMP,
    dt_extracao            TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS product_category (
    productcategoryid      INT,
    name                   VARCHAR(50),
    modifieddate           TIMESTAMP,
    dt_extracao            TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS customer (
    customerid             INT,
    personid               INT,
    storeid                INT,
    modifieddate           TIMESTAMP,
    dt_extracao            TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS store (
    businessentityid       INT,
    name                   VARCHAR(100),
    modifieddate           TIMESTAMP,
    dt_extracao            TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS person (
    businessentityid       INT,
    firstname              VARCHAR(50),
    middlename             VARCHAR(50),
    lastname               VARCHAR(50),
    modifieddate           TIMESTAMP,
    dt_extracao            TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sales_territory (
    territoryid            INT,
    name                   VARCHAR(50),
    countryregioncode      VARCHAR(10),
    group_name             VARCHAR(50),
    modifieddate           TIMESTAMP,
    dt_extracao            TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sales_person (
    businessentityid       INT,
    salesquota             NUMERIC(19,4),
    modifieddate           TIMESTAMP,
    dt_extracao            TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sales_order_header (
    salesorderid           INT,
    orderdate              TIMESTAMP,
    customerid             INT,
    territoryid            INT,
    salespersonid          INT NULL,
    onlineorderflag        BOOLEAN,
    subtotal               NUMERIC(19,4),
    freight                NUMERIC(19,4),
    modifieddate           TIMESTAMP,
    dt_extracao            TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sales_order_detail (
    salesorderdetailid     INT,
    salesorderid           INT,
    productid              INT,
    orderqty               INT,
    unitprice              NUMERIC(19,4),
    unitpricediscount      NUMERIC(19,4),
    linetotal              NUMERIC(38,6),
    modifieddate           TIMESTAMP,
    dt_extracao            TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sales_order_key (
    salesorderid           INT,
    salesorderdetailid     INT
);

CREATE TABLE IF NOT EXISTS stage_status (
    id         SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    estado     VARCHAR(20) NOT NULL DEFAULT 'LIVRE'
               CHECK (estado IN ('LIVRE','EXTRAINDO','PRONTO','CARREGANDO')),
    dt_estado  TIMESTAMP NOT NULL DEFAULT now()
);

INSERT INTO stage_status (id) VALUES (1) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS controle_lote (
    entidade    VARCHAR(100) PRIMARY KEY,
    max_mod     TIMESTAMP NULL,
    linhas      INTEGER NOT NULL DEFAULT 0,
    dt_extracao TIMESTAMP NOT NULL DEFAULT now()
);
