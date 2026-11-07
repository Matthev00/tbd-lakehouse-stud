import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium")


@app.cell
def _():
    import hashlib
    import math
    import re
    from datetime import date, datetime

    import marimo as mo
    import pandas as pd

    from tbd_lakehouse.lab import engines
    from tbd_lakehouse.lab.engines import duckdb_df, snowflake_df_as, spark_df

    # our role is not in the lab helpers by default
    engines.DEMO_ROLES["MARKETING_USER"] = "MARKETING"

    mo.md(
        """
        # Zespół 01 – rola MARKETING

        Marketing może segmentować klientów, ale nie może ich zidentyfikować.
        Rola `MARKETING` (użytkownik `MARKETING_USER`) widzi wszystkie wiersze, a kolumny PII
        w postaci zamaskowanej:

        | `PII_TYPE` | Co widzi MARKETING |
        |---|---|
        | `NAME` | co drugi znak zamieniony na `*` (`Kowalski` → `K*w*l*k*`) |
        | `EMAIL` | pseudonim + prawdziwa domena (`u_3f9a1c22b0@gmail.com`) |
        | `IP` | tylko sieć (`10.1.2.3` → `10.1.0.0`) |
        | `DOB` | tylko rok (`1987-06-14` → `1987-01-01`) |
        | `PHONE`, `ADDRESS`, `CARD` | `***` |

        Gałąź dopisana do `snowflake/sql/mp_pii_string.sql` (DOB: `DATE_FROM_PARTS(YEAR(val), 1, 1)` w `mp_pii_date.sql`):

        ```sql
        WHEN CURRENT_ROLE() = 'MARKETING' THEN
          CASE SYSTEM$GET_TAG_ON_CURRENT_COLUMN('LAKEHOUSE.GOVERNANCE.PII_TYPE')
            WHEN 'NAME'  THEN REGEXP_REPLACE(val, '(.).', '\\\\1*')
            WHEN 'EMAIL' THEN 'u_' || LEFT(SHA2(LOWER(val)), 10)
                              || '@' || SPLIT_PART(val, '@', 2)
            WHEN 'IP'    THEN SPLIT_PART(val, '.', 1) || '.'
                              || SPLIT_PART(val, '.', 2) || '.0.0'
            ELSE '***'
          END
        ```

        Pseudonim e-maila to nasz pomysł: ten sam adres zawsze daje ten sam pseudonim, więc da się
        liczyć i łączyć klientów, a domena pozwala segmentować po dostawcy poczty.
        Miasto i kraj nie mają tagu PII, więc widać je bez zmian.
        """
    )
    return (
        date,
        datetime,
        duckdb_df,
        hashlib,
        math,
        mo,
        pd,
        re,
        snowflake_df_as,
        spark_df,
    )


@app.cell
def _(date, hashlib, re):
    # The same functions as in snowflake/sql/mp_pii_*.sql, written again in Python.
    def m_name(v):
        return None if v is None else re.sub(r"(.).", r"\1*", v)

    def m_email(v):
        if v is None:
            return None
        parts = v.split("@")
        domain = parts[1] if len(parts) > 1 else ""
        return "u_" + hashlib.sha256(v.lower().encode()).hexdigest()[:10] + "@" + domain

    def m_ip(v):
        if v is None:
            return None
        p = v.split(".") + ["", ""]
        return f"{p[0]}.{p[1]}.0.0"

    def m_year(d):
        return None if d is None else date(d.year, 1, 1)

    def m_star(v):
        return "***"

    def same(v):
        return v

    # SUPPORT's functions from the original policy, to check nothing changed for it
    def s_name(v):
        return None if v is None else v[:1] + "***"

    def s_email(v):
        if v is None:
            return None
        parts = v.split("@")
        return "***@" + (parts[1] if len(parts) > 1 else "")

    def s_phone(v):
        return None if v is None else "***" + re.sub(r"[^0-9]", "", v)[-4:]

    def s_ip(v):
        if v is None:
            return None
        p = v.split(".") + ["", ""]
        return f"{p[0]}.{p[1]}.x.x"

    TABLES = {
        "SILVER.CUSTOMERS_CURRENT": {
            "key": "customer_id",
            "MARKETING_USER": {
                "first_name": ("NAME", m_name), "last_name": ("NAME", m_name),
                "email": ("EMAIL", m_email), "phone": ("PHONE", m_star),
                "date_of_birth": ("DOB", m_year), "street": ("ADDRESS", m_star),
                "postal_code": ("ADDRESS", m_star), "city": ("-", same), "country": ("-", same),
            },
            "SUPPORT_USER": {
                "first_name": ("NAME", s_name), "last_name": ("NAME", s_name),
                "email": ("EMAIL", s_email), "phone": ("PHONE", s_phone),
                "date_of_birth": ("DOB", m_year), "street": ("ADDRESS", m_star),
                "postal_code": ("ADDRESS", m_star), "city": ("-", same), "country": ("-", same),
            },
        },
        "SILVER.ORDERS_LATEST": {
            "key": "order_id",
            "MARKETING_USER": {
                "card_last4": ("CARD", m_star), "ip_address": ("IP", m_ip),
                "shipping_street": ("ADDRESS", m_star), "shipping_postal_code": ("ADDRESS", m_star),
                "shipping_country": ("-", same),
            },
            "SUPPORT_USER": {
                "card_last4": ("CARD", same), "ip_address": ("IP", s_ip),
                "shipping_street": ("ADDRESS", m_star), "shipping_postal_code": ("ADDRESS", m_star),
                "shipping_country": ("-", same),
            },
        },
    }
    return (TABLES,)


@app.cell
def _(datetime, math, mo, pd, snowflake_df_as, spark_df):
    def _lower(df):
        df.columns = [c.lower() for c in df.columns]
        return df

    def sf(sql, user):
        return _lower(snowflake_df_as(sql.format(db="LAKEHOUSE"), user))

    def sp(sql, user):
        return _lower(spark_df(sql, user))

    ENGINES = {"Snowflake": sf, "Spark": sp}

    def norm(x):
        if x is None or (isinstance(x, float) and math.isnan(x)) or x is pd.NaT:
            return None
        if isinstance(x, (datetime, pd.Timestamp)):
            return x.date()
        return x

    def check(table, spec_all, user, n=30):
        """Masked rows as `user` vs raw rows as PII_ADMIN_USER, in both engines."""
        key, spec = spec_all["key"], spec_all[user]
        cols = ", ".join([key] + list(spec))
        out = []
        for engine, run in ENGINES.items():
            masked = run(f"SELECT {cols} FROM {{db}}.{table} ORDER BY {key} LIMIT {n}", user)
            keys = ", ".join(f"'{k}'" for k in masked[key])
            raw = run(f"SELECT {cols} FROM {{db}}.{table} WHERE {key} IN ({keys})", "PII_ADMIN_USER")
            m = raw.merge(masked, on=key, suffixes=("_raw", "_masked"))
            for col, (pii, fn) in spec.items():
                expected = [norm(fn(norm(v))) for v in m[f"{col}_raw"]]
                got = [norm(v) for v in m[f"{col}_masked"]]
                bad = sum(e != g for e, g in zip(expected, got))
                out.append({
                    "silnik": engine, "tabela": table, "kolumna": col, "PII_TYPE": pii,
                    "wiersze": len(m), "niezgodne": bad,
                    "przykład": got[0] if got else None,
                    "wynik": "PASS" if len(m) > 0 and bad == 0 else "FAIL",
                })
        return pd.DataFrame(out)

    def summary(df):
        """One row per (table, column): PASS/FAIL per engine + a masked example."""
        res = df.pivot_table(index=["tabela", "kolumna", "PII_TYPE"], columns="silnik",
                             values="wynik", aggfunc="first", sort=False).reset_index()
        ex = df[df["silnik"] == "Snowflake"][["tabela", "kolumna", "wiersze", "przykład"]]
        res = res.merge(ex, on=["tabela", "kolumna"])
        res["tabela"] = res["tabela"].str.replace("SILVER.", "", regex=False)
        res["przykład"] = res["przykład"].astype(str)
        return res[["tabela", "kolumna", "PII_TYPE", "przykład", "wiersze", "Snowflake", "Spark"]]

    def show(df):
        return mo.ui.table(df, page_size=50, selection=None, show_column_summaries=False)

    return check, sf, show, summary


@app.cell
def _(TABLES, check, mo, pd, show, summary):
    marketing = pd.concat([check(t, s, "MARKETING_USER") for t, s in TABLES.items()], ignore_index=True)
    ok_m = (marketing["wynik"] == "PASS").all()
    mo.vstack([
        mo.md("## 1. MARKETING_USER: zamaskowana wartość = nasza funkcja(wartość jawna)"),
        mo.md("Te same wiersze czytamy jako `PII_ADMIN_USER` (jawne) i jako `MARKETING_USER`, w Snowflake i w Sparku przez Horizon."),
        mo.callout(mo.md("**Wszystkie kolumny: PASS**" if ok_m else "**Są kolumny z FAIL**"), kind="success" if ok_m else "danger"),
        show(summary(marketing)),
    ])
    return


@app.cell
def _(mo, sf, show):
    _sql = "SELECT country, COUNT(*) AS klienci FROM {db}.SILVER.CUSTOMERS_CURRENT GROUP BY 1 ORDER BY 1"
    _users = ["PII_ADMIN_USER", "MARKETING_USER", "SUPPORT_USER"]
    rows = None
    for _u in _users:
        _df = sf(_sql, _u).rename(columns={"klienci": _u})
        rows = _df if rows is None else rows.merge(_df, on="country", how="outer")
    rows = rows.fillna(0)
    ok_all = (rows["MARKETING_USER"] == rows["PII_ADMIN_USER"]).all()
    ok_sup = set(rows.loc[rows["SUPPORT_USER"] > 0, "country"]) <= {"PL", "NL"}
    mo.vstack([
        mo.md(
            """
            ## 2. Które wiersze CUSTOMERS_CURRENT widzi MARKETING

            Na `SILVER.CUSTOMERS_CURRENT` działa row access policy `GOVERNANCE.RAP_SUPPORT_COUNTRY`.
            Przepuszcza wszystkie wiersze dla ról z listy `all_rows_roles` (dopisaliśmy tam `MARKETING`
            w `snowflake/governance.tf`), a pozostałym tylko kraje przypisane w `SUPPORT_COUNTRY_MAP`.
            Marketing segmentuje wszystkich klientów, więc widzi wszystkie kraje, a `SUPPORT_USER` dalej tylko PL i NL.
            """
        ),
        mo.callout(mo.md(f"MARKETING widzi tyle samo wierszy co PII_ADMIN: **{'PASS' if ok_all else 'FAIL'}** · "
                         f"SUPPORT tylko PL/NL: **{'PASS' if ok_sup else 'FAIL'}**"),
                   kind="success" if ok_all and ok_sup else "danger"),
        show(rows),
    ])
    return


@app.cell
def _(duckdb_df, mo, pd, show):
    _out = []
    for _t in ["SILVER.CUSTOMERS_CURRENT", "SILVER.ORDERS_LATEST"]:
        try:
            duckdb_df(f"SELECT * FROM {{db}}.{_t} LIMIT 1", "MARKETING_USER")
            _out.append({"tabela": _t, "wynik": "FAIL (DuckDB odczytał tabelę)", "błąd": ""})
        except Exception as e:  # expected
            _out.append({"tabela": _t, "wynik": "PASS (odmowa)", "błąd": str(e)[:70]})
    mo.vstack([
        mo.md("## 3. DuckDB dalej nie ma dostępu\n\nDuckDB nie umie server-side scan planning, więc Horizon nie wydaje mu tabel z maskowaniem."),
        show(pd.DataFrame(_out)),
    ])
    return


@app.cell
def _(TABLES, check, mo, pd, show, summary):
    support = pd.concat([check(t, s, "SUPPORT_USER") for t, s in TABLES.items()], ignore_index=True)
    ok_s = (support["wynik"] == "PASS").all()
    mo.vstack([
        mo.md("## 4. SUPPORT_USER widzi to samo co przed zmianą\n\nPorównujemy z funkcjami z oryginalnej gałęzi `SUPPORT` w `mp_pii_string.sql` i `mp_pii_date.sql`."),
        mo.callout(mo.md("**SUPPORT bez zmian: PASS**" if ok_s else "**SUPPORT: są różnice**"), kind="success" if ok_s else "danger"),
        show(summary(support)),
    ])
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()
