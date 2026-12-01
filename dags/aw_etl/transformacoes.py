import pandas as pd

from aw_etl.util import q4, como_int


def transformar_dim_produto(product, subcategory, category):
    prod = product.copy()
    prod["productsubcategoryid"] = como_int(prod["productsubcategoryid"])

    sub = subcategory[["productsubcategoryid", "productcategoryid", "name"]].rename(
        columns={"name": "nome_subcategoria"}).copy()
    sub["productsubcategoryid"] = como_int(sub["productsubcategoryid"])
    sub["productcategoryid"] = como_int(sub["productcategoryid"])

    cat = category[["productcategoryid", "name"]].rename(
        columns={"name": "nome_categoria"}).copy()
    cat["productcategoryid"] = como_int(cat["productcategoryid"])

    df = prod.merge(sub, on="productsubcategoryid", how="left")
    df = df.merge(cat, on="productcategoryid", how="left")

    return pd.DataFrame({
        "id_produto_origem": df["productid"],
        "nome_produto": df["name"],
        "numero_produto": df["productnumber"],
        "cor": df["color"],
        "subcategoria": df["nome_subcategoria"].fillna("Sem subcategoria"),
        "categoria": df["nome_categoria"].fillna("Sem categoria"),
    })


def transformar_dim_cliente(customer, store, person):
    cli = customer.copy()
    cli["storeid"] = como_int(cli["storeid"])
    cli["personid"] = como_int(cli["personid"])

    loja = store[["businessentityid", "name"]].rename(
        columns={"businessentityid": "storeid", "name": "nome_loja"}).copy()
    loja["storeid"] = como_int(loja["storeid"])

    pes = person[["businessentityid", "firstname", "middlename", "lastname"]].rename(
        columns={"businessentityid": "personid"}).copy()
    pes["personid"] = como_int(pes["personid"])

    df = cli.merge(loja, on="storeid", how="left")
    df = df.merge(pes, on="personid", how="left")

    def _nome(row):
        if pd.notna(row["nome_loja"]) and row["nome_loja"]:
            return row["nome_loja"]
        if pd.notna(row["firstname"]) and row["firstname"]:
            partes = [row["firstname"]]
            if pd.notna(row["middlename"]) and row["middlename"]:
                partes.append(row["middlename"])
            partes.append(row["lastname"])
            return " ".join(partes)
        return "Cliente sem nome"

    df["nome_cliente"] = df.apply(_nome, axis=1)
    df["tipo_cliente"] = df["storeid"].apply(lambda x: "Loja" if pd.notna(x) else "Pessoa")
    return pd.DataFrame({
        "id_cliente_origem": df["customerid"],
        "nome_cliente": df["nome_cliente"],
        "tipo_cliente": df["tipo_cliente"],
    })


def transformar_dim_territorio(sales_territory):
    return pd.DataFrame({
        "id_territorio_origem": sales_territory["territoryid"],
        "regiao": sales_territory["name"],
        "pais": sales_territory["countryregioncode"],
        "grupo": sales_territory["group_name"],
    })


def transformar_dim_vendedor(sales_person, person):
    df = sales_person.merge(person[["businessentityid", "firstname", "lastname"]],
                            on="businessentityid", how="inner")
    return pd.DataFrame({
        "id_vendedor_origem": df["businessentityid"],
        "nome_vendedor": df["firstname"] + " " + df["lastname"],
        "cota_vendas": df["salesquota"],
    })


def transformar_fato_vendas(header, detail):
    h = header.rename(columns={"modifieddate": "modifieddate_h"})
    df = detail.merge(
        h[["salesorderid", "customerid", "territoryid", "salespersonid",
           "onlineorderflag", "orderdate", "subtotal", "freight", "modifieddate_h"]],
        on="salesorderid", how="inner")

    max_item = (detail.groupby("salesorderid", as_index=False)["modifieddate"].max()
                .rename(columns={"modifieddate": "max_detail_mod"}))
    df = df.merge(max_item, on="salesorderid", how="left")
    df["dt_modificacao"] = df[["modifieddate_h", "max_detail_mod"]].max(axis=1)

    qtd = df["orderqty"].tolist()
    preco = df["unitprice"].tolist()
    desc = df["unitpricediscount"].tolist()
    frete = df["freight"].tolist()
    linha = df["linetotal"].tolist()
    subtotal = df["subtotal"].tolist()

    from decimal import Decimal
    valor_bruto = [q4(int(q) * p) for q, p in zip(qtd, preco)]
    valor_desconto = [q4(int(q) * p * d) for q, p, d in zip(qtd, preco, desc)]
    valor_liquido = [q4(int(q) * p * (1 - d)) for q, p, d in zip(qtd, preco, desc)]
    frete_rateado = [q4(f * lt / st) if st != 0 else Decimal("0.0000")
                     for f, lt, st in zip(frete, linha, subtotal)]

    return pd.DataFrame({
        "sales_order_id": df["salesorderid"],
        "sales_order_detail_id": df["salesorderdetailid"],
        "id_produto": df["productid"],
        "id_cliente": df["customerid"],
        "id_territorio": df["territoryid"],
        "id_vendedor": [int(v) if pd.notna(v) else 0 for v in df["salespersonid"].tolist()],
        "flag_online": [bool(v) for v in df["onlineorderflag"].tolist()],
        "data_pedido": [pd.Timestamp(v).date() for v in df["orderdate"].tolist()],
        "quantidade": df["orderqty"],
        "preco_unitario": df["unitprice"],
        "desconto_pct": df["unitpricediscount"],
        "valor_bruto": valor_bruto,
        "valor_desconto": valor_desconto,
        "valor_liquido": valor_liquido,
        "frete_rateado": frete_rateado,
        "dt_modificacao": df["dt_modificacao"],
    })
