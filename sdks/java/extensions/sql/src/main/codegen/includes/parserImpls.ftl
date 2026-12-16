<#-- Licensed to the Apache Software Foundation (ASF) under one or more contributor
  license agreements. See the NOTICE file distributed with this work for additional
  information regarding copyright ownership. The ASF licenses this file to
  You under the Apache License, Version 2.0 (the "License"); you may not use
  this file except in compliance with the License. You may obtain a copy of
  the License at http://www.apache.org/licenses/LICENSE-2.0 Unless required
  by applicable law or agreed to in writing, software distributed under the
  License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS
  OF ANY KIND, either express or implied. See the License for the specific
  language governing permissions and limitations under the License. -->

boolean IfNotExistsOpt() :
{
}
{
    <IF> <NOT> <EXISTS> { return true; }
|
    { return false; }
}

boolean IfExistsOpt() :
{
}
{
    <IF> <EXISTS> { return true; }
|
    { return false; }
}

boolean CascadeOpt() :
{
}
{
    <CASCADE> { return true; }
|
    { return false; }
}

SqlNodeList Options() :
{
    final Span s;
    final List<SqlNode> list = new ArrayList<SqlNode>();
}
{
    <OPTIONS> { s = span(); } <LPAREN>
    [
        Option(list)
        (
            <COMMA>
            Option(list)
        )*
    ]
    <RPAREN> {
        return new SqlNodeList(list, s.end(this));
    }
}

void Option(List<SqlNode> list) :
{
    final SqlIdentifier id;
    final SqlNode value;
}
{
    id = SimpleIdentifier()
    value = Literal() {
        list.add(id);
        list.add(value);
    }
}

List<Schema.Field> FieldListParens() :
{
    final List<Schema.Field> fields;
}
{
    <LPAREN>
        fields = FieldListBody(null)
    <RPAREN>
    {
        return fields;
    }
}

List<Schema.Field> FieldListAngular() :
{
    final List<Schema.Field> fields;
}
{
    <LT>
        fields = FieldListBody(null)
    <GT>
    {
        return fields;
    }
}

List<Schema.Field> FieldListBody(SqlNodeList primaryKey) :
{
    final List<Schema.Field> fields = new ArrayList<Schema.Field>();
    Schema.Field field = null;
}
{
    field = Field(primaryKey) { fields.add(field); }
    (
        <COMMA> field = Field(primaryKey) { fields.add(field); }
    )*
    {
        return fields;
    }
}

/**
 * A column definition. Columns declared PRIMARY KEY are added to primaryKey, which is null where
 * keys aren't allowed: only CREATE EXTERNAL TABLE's own columns can be keys.
 */
Schema.Field Field(SqlNodeList primaryKey) :
{
    final String name;
    final Schema.FieldType type;
    final boolean nullable;
    Schema.Field field = null;
    SqlNode comment = null;
    final Span s;
}
{
    name = Identifier()
    type = FieldType()
    {
        field = Schema.Field.of(name, type);
    }
    (
        <NULL> { field = field.withNullable(true); }
    |
        <NOT> <NULL> { field = field.withNullable(false); }
    |
        { field = field.withNullable(true); }
    )
    [
        LOOKAHEAD(1, { primaryKey != null })
        <PRIMARY> { s = span(); } <KEY> NotEnforced(s)
        { primaryKey.add(new SqlIdentifier(name, s.pos())); }
    ]
    [
        <COMMENT> comment = StringLiteral()
        {
            if (comment != null) {
                String commentString =
                    ((NlsString) SqlLiteral.value(comment)).getValue();
                field = field.withDescription(commentString);
            }
        }
    ]
    {
        return field;
    }
}

/** The NOT ENFORCED that must follow a PRIMARY KEY. */
void NotEnforced(Span s) :
{
}
{
    <NOT> <ENFORCED>
|
    { throw SqlDdlNodes.enforcedPrimaryKey(s.end(this)); }
}

SqlNodeList PropertyList() :
{
    SqlNodeList list = new SqlNodeList(getPos());
    SqlNode property;
}
{
    property = Property() { list.add(property); }
    (
        <COMMA> property = Property() { list.add(property); }
    )*
    {
        return list;
    }
}


SqlNode Property() :
{
    SqlNode key;
    SqlNode value;
}
{
    key = StringLiteral()
    <EQ>
    value = StringLiteral()
    {
        SqlNodeList pair = new SqlNodeList(getPos());
        pair.add(key);
        pair.add(value);
        return pair;
    }
}

SqlNodeList ArgList() :
{
    SqlNodeList list = new SqlNodeList(getPos());
    SqlNode property;
}
{
    property = StringLiteral() { list.add(property); }
    (
        <COMMA> property = StringLiteral() { list.add(property); }
    )*
    {
        return list;
    }
}

/**
 * CREATE CATALOG ( IF NOT EXISTS )? catalog_name
 *   TYPE type_name
 *   ( PROPERTIES '(' key = value ( ',' key = value )* ')' )?
 */
SqlCreate SqlCreateCatalog(Span s, boolean replace) :
{
    final boolean ifNotExists;
    final SqlNode catalogName;
    final SqlNode type;
    SqlNodeList properties = null;
}
{

    <CATALOG> {
        s.add(this);
    }

    ifNotExists = IfNotExistsOpt()
    (
        catalogName = StringLiteral()
        |
        catalogName = SimpleIdentifier()
    )
    <TYPE>
    (
        type = StringLiteral()
        |
        type = SimpleIdentifier()
    )
    [ <PROPERTIES> <LPAREN> properties = PropertyList() <RPAREN> ]

    {
        return new SqlCreateCatalog(
            s.end(this),
            replace,
            ifNotExists,
            catalogName,
            type,
            properties);
    }
}

/**
 * USE CATALOG catalog_name
 */
SqlCall SqlUseCatalog(Span s, String scope) :
{
    final SqlNode catalogName;
}
{
    <USE> {
        s.add(this);
    }
    <CATALOG>
    (
        catalogName = StringLiteral()
        |
        catalogName = SimpleIdentifier()
    )
    {
        return new SqlUseCatalog(
            s.end(this),
            scope,
            catalogName);
    }
}


/**
 * ALTER CATALOG catalog_name
 *   [ SET (key1=val1, key2=val2, ...) ]
 *   [ (RESET | UNSET) (key1, key2, ...) ]
 */
SqlCall SqlAlterCatalog(Span s, String scope) :
{
    final SqlNode catalogName;
    SqlNodeList setProps = null;
    SqlNodeList resetProps = null;
}
{
    <ALTER> {
        s.add(this);
    }
    <CATALOG>
    (
        catalogName = CompoundIdentifier()
        |
        catalogName = StringLiteral()
    )
    [ <SET> <LPAREN> setProps = PropertyList() <RPAREN> ]
    [ (<RESET> | <UNSET>) <LPAREN> resetProps = ArgList() <RPAREN> ]

    {
        return new SqlAlterCatalog(
            s.end(this),
            scope,
            catalogName,
            setProps,
            resetProps);
    }
}


SqlDrop SqlDropCatalog(Span s, boolean replace) :
{
    final boolean ifExists;
    final SqlNode catalogName;
}
{
    <CATALOG> ifExists = IfExistsOpt()
    (
        catalogName = StringLiteral()
        |
        catalogName = SimpleIdentifier()
    )
    {
        return new SqlDropCatalog(s.end(this), ifExists, catalogName);
    }
}

/**
 * SHOW CATALOGS [ LIKE regex_pattern ]
 */
SqlCall SqlShowCatalogs(Span s) :
{
    SqlNode regex = null;
}
{
    <SHOW> <CATALOGS> { s.add(this); }
    [ <LIKE> regex = StringLiteral() ]
    {
        List<String> path = new ArrayList<String>();
        path.add("beamsystem");
        path.add("catalogs");
        SqlNodeList selectList = SqlNodeList.of(SqlIdentifier.star(s.end(this)));
        SqlIdentifier from = new SqlIdentifier(path, s.end(this));
        SqlNode where = null;
        if (regex != null) {
            SqlIdentifier nameIdentifier = new SqlIdentifier("NAME", s.end(this));
            where = SqlStdOperatorTable.LIKE.createCall(
                s.end(this),
                nameIdentifier, regex);
        }

        return new SqlSelect(
            s.end(this),
            null,
            selectList,
            from,
            where,
            null,
            null,
            null,
            null,
            null,
            null,
            null);
    }
}


/**
 * CREATE DATABASE ( IF NOT EXISTS )? ( catalog_name '.' )? database_name
 */
SqlCreate SqlCreateDatabase(Span s, boolean replace) :
{
    final boolean ifNotExists;
    final SqlIdentifier databaseName;
}
{
    <DATABASE> {
        s.add(this);
    }

    ifNotExists = IfNotExistsOpt()
    databaseName = CompoundIdentifier()

    {
        return new SqlCreateDatabase(
            s.end(this),
            replace,
            ifNotExists,
            databaseName);
    }
}

/**
 * USE [ DATABASE ] ( catalog_name '.' )? database_name
 */
SqlCall SqlUseDatabase(Span s, String scope) :
{
    final SqlIdentifier databaseName;
}
{
    <USE> {
        s.add(this);
    }
    [ <DATABASE> ]
    databaseName = CompoundIdentifier()
    {
        return new SqlUseDatabase(
            s.end(this),
            scope,
            databaseName);
    }
}

/**
 * DROP DATABASE [ IF EXISTS ] database_name [ RESTRICT | CASCADE ]
 */
SqlDrop SqlDropDatabase(Span s, boolean replace) :
{
    final boolean ifExists;
    final SqlIdentifier databaseName;
    final boolean cascade;
}
{
    <DATABASE>
    ifExists = IfExistsOpt()
    databaseName = CompoundIdentifier()

    cascade = CascadeOpt()

    {
        return new SqlDropDatabase(s.end(this), ifExists, databaseName, cascade);
    }
}

/**
 * SHOW DATABASES [ ( FROM | IN )? catalog_name ] [LIKE regex_pattern ]
 */
SqlCall SqlShowDatabases(Span s) :
{
    SqlIdentifier catalogName = null;
    SqlNode regex = null;
}
{
    <SHOW> <DATABASES> { s.add(this); }
    [ ( <FROM> | <IN> ) catalogName = SimpleIdentifier() ]
    [ <LIKE> regex = StringLiteral() ]
    {
        List<String> path = new ArrayList<String>();
        path.add("beamsystem");
        path.add("databases");
        SqlNodeList selectList = SqlNodeList.of(SqlIdentifier.star(s.end(this)));
        SqlNode where = null;
        if (regex != null) {
            SqlIdentifier nameIdentifier = new SqlIdentifier("NAME", s.end(this));
            where = SqlStdOperatorTable.LIKE.createCall(
                s.end(this),
                nameIdentifier, regex);
        }
        if (catalogName != null) {
            path.add(catalogName.getSimple());
        } else {
            path.add("__current_catalog__");
        }
        SqlIdentifier from = new SqlIdentifier(path, s.end(this));

        return new SqlSelect(
            s.end(this),
            null,
            selectList,
            from,
            where,
            null,
            null,
            null,
            null,
            null,
            null,
            null);
    }
}

/**
 * SHOW CURRENT ( CATALOG | DATABASE )
 */
SqlCall SqlShowCurrent(Span s) :
{
}
{
    <SHOW> <CURRENT> { s.add(this); }
    {
        List<String> path = new ArrayList<String>();
        path.add("beamsystem");
    }
    (
        <CATALOG> {
            path.add("__current_catalog__");
        }
    |
        <DATABASE> {
            path.add("__current_database__");
        }
    )
    {
        if (path.size() != 2) {
            throw new ParseException(
                "Expected SHOW CURRENT CATALOG or SHOW CURRENT DATABASE");
        }
        SqlNodeList selectList = SqlNodeList.of(SqlIdentifier.star(s.end(this)));
        SqlIdentifier from = new SqlIdentifier(path, s.end(this));

        return new SqlSelect(
            s.end(this),
            null,
            selectList,
            from,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null);
    }
}

SqlNodeList PartitionFieldsParens() :
{
    final SqlNodeList partitions;
}
{
    <LPAREN>
    partitions = PartitionFieldList()
    <RPAREN>
    {
        return partitions;
    }
}

SqlNodeList PartitionFieldList() :
{
    final List<SqlNode> list = new ArrayList<SqlNode>();
    SqlNode field;
}
{
    field = StringLiteral() { list.add(field); }
    (
        <COMMA> field = StringLiteral() { list.add(field); }
    )*
    {
        return new SqlNodeList(list, getPos());
    }
}

/**
 * Note: This example is probably out of sync with the code.
 *
 * CREATE EXTERNAL TABLE ( IF NOT EXISTS )?
 *   ( catalog_name '.' )? ( database_name '.' )? table_name
 *   '(' column_def ( ',' column_def )*
 *     ( ',' PRIMARY KEY '(' column_name ( ',' column_name )* ')' NOT ENFORCED )? ')'
 *   TYPE type_name
 *   ( PARTITIONED BY '(' partition_field ( ',' partition_field )* ')' )?
 *   ( COMMENT comment_string )?
 *   ( LOCATION location_string )?
 *   ( TBLPROPERTIES tbl_properties )?
 *
 * column_def:
 *   column_name type ( NULL | NOT NULL )? ( PRIMARY KEY NOT ENFORCED )? ( COMMENT comment_string )?
 */
SqlCreate SqlCreateExternalTable(Span s, boolean replace) :
{
    final boolean ifNotExists;
    final SqlIdentifier id;
    List<Schema.Field> fieldList = null;
    final SqlNodeList columnKey = new SqlNodeList(SqlParserPos.ZERO);
    SqlNodeList primaryKey = null;
    final Span primaryKeySpan;
    final SqlNode type;
    SqlNodeList partitionFields = null;
    SqlNode comment = null;
    SqlNode location = null;
    SqlNode tblProperties = null;
}
{

    <EXTERNAL> <TABLE> {
        s.add(this);
    }

    ifNotExists = IfNotExistsOpt()
    id = CompoundIdentifier()
    <LPAREN>
    fieldList = FieldListBody(columnKey)
    [
        <COMMA> <PRIMARY> { primaryKeySpan = span(); } <KEY>
        primaryKey = ParenthesizedSimpleIdentifierList()
        NotEnforced(primaryKeySpan)
    ]
    <RPAREN>
    {
        if (!columnKey.isEmpty()) {
            if (columnKey.size() > 1 || primaryKey != null) {
                throw new ParseException("A table can have only one PRIMARY KEY. Declare a key on "
                    + "several columns as PRIMARY KEY (column, ...) NOT ENFORCED after the columns.");
            }
            primaryKey = columnKey;
        }
    }
    <TYPE>
    (
        type = StringLiteral()
    |
        type = SimpleIdentifier()
    )
    [ <PARTITIONED> <BY> partitionFields = PartitionFieldsParens() ]
    [ <COMMENT> comment = StringLiteral() ]
    [ <LOCATION> location = StringLiteral() ]
    [ <TBLPROPERTIES> tblProperties = StringLiteral() ]
    {
        return
            new SqlCreateExternalTable(
                s.end(this),
                replace,
                ifNotExists,
                id,
                fieldList,
                primaryKey,
                type,
                partitionFields,
                comment,
                location,
                tblProperties);
    }
}

/**
 * Loosely following Flink's grammar: https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/alter/#alter-table
 * ALTER TABLE table_name
 *   [ ADD COLUMNS <column_def, column_def, ...> ]
 *   [ DROP COLUMNS <column_name, column_name> ]
 *   [ ADD PARTITIONS <partition_field, partition_field, ...> ]
 *   [ DROP PARTITIONS <partition_field, partition_field, ...> ]
 *   [ ADD PRIMARY KEY (column_name, column_name, ...) NOT ENFORCED ]
 *   [ DROP PRIMARY KEY ]
 *   [ SET (key1=val1, key2=val2, ...) ]
 *   [ (RESET | UNSET) (key1, key2, ...) ]
 */
SqlCall SqlAlterTable(Span s, String scope) :
{
    final SqlNode tableName;
    SqlNodeList columnsToDrop = null;
    List<Schema.Field> columnsToAdd = null;
    SqlNodeList partitionsToDrop = null;
    SqlNodeList partitionsToAdd = null;
    SqlNodeList primaryKeyToAdd = null;
    boolean dropPrimaryKey = false;
    final Span primaryKeySpan;
    SqlNodeList setProps = null;
    SqlNodeList resetProps = null;
}
{
    <ALTER> {
        s.add(this);
    }
    <TABLE>
    tableName = CompoundIdentifier()

    [ <DROP> (
      <COLUMNS> columnsToDrop = ParenthesizedSimpleIdentifierList()
        |
      <PARTITIONS> partitionsToDrop = ParenthesizedLiteralOptionCommaList()
        |
      <PRIMARY> <KEY> { dropPrimaryKey = true; }
    ) ]

    [ <ADD> (
      <COLUMNS> columnsToAdd = FieldListParens()
        |
      <PARTITIONS> partitionsToAdd = ParenthesizedLiteralOptionCommaList()
        |
      <PRIMARY> { primaryKeySpan = span(); } <KEY>
      primaryKeyToAdd = ParenthesizedSimpleIdentifierList()
      NotEnforced(primaryKeySpan)
    ) ]

    [ (<RESET> | <UNSET>) <LPAREN> resetProps = ArgList() <RPAREN> ]
    [ <SET> <LPAREN> setProps = PropertyList() <RPAREN> ]

    {
        return new SqlAlterTable(
            s.end(this),
            scope,
            tableName,
            columnsToAdd,
            columnsToDrop,
            partitionsToAdd,
            partitionsToDrop,
            setProps,
            resetProps,
            primaryKeyToAdd,
            dropPrimaryKey);
    }
}

SqlCreate SqlCreateFunction(Span s, boolean replace) :
{
    boolean isAggregate = false;
    final SqlIdentifier name;
    final SqlNode jarName;
}
{
    (
        <AGGREGATE> {
            isAggregate = true;
        }
    )?
    <FUNCTION> {
        s.add(this);
    }
    name = CompoundIdentifier()
    <USING> <JAR>
        jarName = StringLiteral()
    {
        return
            new SqlCreateFunction(
                s.end(this),
                replace,
                name,
                jarName,
                isAggregate);
    }
}

SqlCreate SqlCreateTableNotSupportedMessage(Span s, boolean replace) :
{
}
{
  <TABLE>
  {
    throw new ParseException("'CREATE TABLE' is not supported in SQL. You can use "
    + "'CREATE EXTERNAL TABLE' to register an external data source to SQL. For more details, "
    + "please check: https://beam.apache.org/documentation/dsls/sql/create-external-table");
  }
}

SqlDrop SqlDropTable(Span s, boolean replace) :
{
    final boolean ifExists;
    final SqlIdentifier id;
}
{
    <TABLE> ifExists = IfExistsOpt() id = CompoundIdentifier() {
        return SqlDdlNodes.dropTable(s.end(this), ifExists, id);
    }
}

/**
 * SHOW TABLES [ ( FROM | IN )? [ catalog_name '.' ] database_name ] [ LIKE regex_pattern ]
 */
SqlCall SqlShowTables(Span s) :
{
    SqlIdentifier databaseCatalog = null;
    SqlNode regex = null;
}
{
    <SHOW> <TABLES> { s.add(this); }
    [ (<FROM> | <IN>) databaseCatalog = CompoundIdentifier() ]
    [ <LIKE> regex = StringLiteral() ]
    {
        List<String> path = new ArrayList<String>();
        path.add("beamsystem");
        path.add("tables");
        SqlNodeList selectList = SqlNodeList.of(SqlIdentifier.star(s.end(this)));
        SqlNode where = null;
        if (regex != null) {
            SqlIdentifier nameIdentifier = new SqlIdentifier("NAME", s.end(this));
            where = SqlStdOperatorTable.LIKE.createCall(
                s.end(this),
                nameIdentifier, regex);
        }
        if (databaseCatalog != null) {
            List<String> components = databaseCatalog.names;
            if (components.size() == 1) {
                path.add("__current_catalog__");
                path.add(components.get(0));
            } else if (components.size() == 2) {
                path.addAll(components);
            } else {
                throw new ParseException(
                    "SHOW TABLES FROM/IN accepts at most a catalog name and a database name.");
            }
        } else {
            path.add("__current_catalog__");
            path.add("__current_database__");
        }
        SqlIdentifier from = new SqlIdentifier(path, s.end(this));

        return new SqlSelect(
            s.end(this),
            null,
            selectList,
            from,
            where,
            null,
            null,
            null,
            null,
            null,
            null,
            null);
    }
}


Schema.FieldType FieldType() :
{
    final SqlTypeName collectionTypeName;
    Schema.FieldType fieldType;
    final Span s = Span.of();
}
{
    (
        fieldType = Map()
    |
        fieldType = Array()
    |
        fieldType = Row()
    |
        fieldType = SimpleType()
    )
    {
        return fieldType;
    }
}

Schema.FieldType Array() :
{
    final Schema.FieldType arrayElementType;
}
{
    <ARRAY> <LT> arrayElementType = FieldType() <GT>
    {
        return Schema.FieldType.array(arrayElementType);
    }

}

Schema.FieldType Map() :
{
    final Schema.FieldType mapKeyType;
    final Schema.FieldType mapValueType;
}
{
    <MAP>
        <LT>
            mapKeyType = SimpleType()
        <COMMA>
            mapValueType = FieldType()
        <GT>
    {
        return Schema.FieldType.map(mapKeyType, mapValueType);
    }
}

Schema.FieldType Row() :
{
    final List<Schema.Field> fields;
}
{
    <ROW> fields = RowFields()
    {
        Schema rowSchema = Schema.builder().addFields(fields).build();
        return Schema.FieldType.row(rowSchema);
    }
}

List<Schema.Field> RowFields() :
{
    final List<Schema.Field> fields;
}
{
    (
        fields = FieldListParens()
    |
        fields = FieldListAngular()
    )
    {
        return fields;
    }
}

Schema.FieldType SimpleType() :
{
    final Span s = Span.of();
    final SqlTypeNameSpec simpleTypeName;
}
{
    simpleTypeName = SqlTypeName(s)
    {
        s.end(this);
        return CalciteUtils.toFieldType(simpleTypeName);
    }
}

/**
 * CALL ( catalog_name '.' )? ( namespace '.' )? procedure_name
 *   '(' ( arg ( ',' arg )* )? ')'
 *
 * where arg := ( param_name '=>' )? value, and a value is a literal or an
 * ARRAY[...], MAP[...] or ROW(...) of values
 */
SqlCall SqlCallProcedure(Span s) :
{
    final SqlIdentifier procedureName;
    final List<SqlNode> args = new ArrayList<SqlNode>();
}
{
    <CALL> {
        s.add(this);
    }
    procedureName = CompoundIdentifier()
    <LPAREN>
    [
        LOOKAHEAD({ getToken(1).kind != RPAREN })
        CallProcedureArg(args)
        // A comma always starts another argument, so don't look past it.
        ( LOOKAHEAD(1) <COMMA> CallProcedureArg(args) )*
    ]
    <RPAREN>
    {
        return new SqlCallProcedure(s.end(this), procedureName, args);
    }
}

/**
 * A CALL argument: ( param_name '=>' )? expression
 */
void CallProcedureArg(List<SqlNode> list) :
{
    SqlIdentifier name = null;
    SqlNode e;
}
{
    [
        LOOKAHEAD({ getToken(2).kind == NAMED_ARGUMENT_ASSIGNMENT })
        name = CallProcedureArgName()
        <NAMED_ARGUMENT_ASSIGNMENT>
    ]
    e = Expression(ExprContext.ACCEPT_NON_QUERY)
    {
        if (name != null) {
            e = SqlStdOperatorTable.ARGUMENT_ASSIGNMENT.createCall(
                Span.of(name, e).pos(), e, name);
        }
        list.add(e);
    }
}

/**
 * The name of a named CALL argument. Unlike a function argument's name, it may
 * be a reserved word, since Iceberg's procedures use names like TABLE and WHERE.
 */
SqlIdentifier CallProcedureArgName() :
{
    final SqlIdentifier name;
}
{
    (
        LOOKAHEAD(1) name = SimpleIdentifier()
    |
        LOOKAHEAD({ Character.isLetter(getToken(1).image.charAt(0)) })
        name = ReservedWordAsIdentifier()
    )
    {
        return name;
    }
}

JAVACODE SqlIdentifier ReservedWordAsIdentifier() {
    getNextToken();
    return new SqlIdentifier(token.image, getPos());
}

SqlSetOptionBeam SqlSetOptionBeam(Span s, String scope) :
{
    SqlIdentifier name;
    final SqlNode val;
}
{
    (
        <SET> {
            s.add(this);
        }
        name = CompoundIdentifier()
        <EQ>
        (
            val = Literal()
        |
            val = SimpleIdentifier()
        |
            <ON> {
                // OFF is handled by SimpleIdentifier, ON handled here.
                val = new SqlIdentifier(token.image.toUpperCase(Locale.ROOT),
                    getPos());
            }
        )
        {
            return new SqlSetOptionBeam(s.end(val), scope, name, val);
        }
    |
        <RESET> {
            s.add(this);
        }
        (
            name = CompoundIdentifier()
        |
            <ALL> {
                name = new SqlIdentifier(token.image.toUpperCase(Locale.ROOT),
                    getPos());
            }
        )
        {
            return new SqlSetOptionBeam(s.end(name), scope, name, null);
        }
    )
}

/**
 * Parses the WITH clause of a table in FROM or of an INSERT target and folds it into the table's
 * name; see TableClause. (see also build.gradle)
 */
SqlNode TableClauseOpt(SqlNode tableRef, TableClause.Role role) :
{
    final Map<String, Object> withOptions = new LinkedHashMap<String, Object>();
}
{
    [ AddTableOptions(withOptions) ]
    {
        return TableClause.fold(tableRef, role, withOptions);
    }
}

/**
 * Parses the WITH clause of a table function call in FROM. Folds a CHANGES(...) call and its WITH
 * clause into the name of the table it reads; see TableClause. (see also build.gradle)
 */
SqlNode ChangesCallOpt(SqlNode tableRef) :
{
    final Map<String, Object> withOptions = new LinkedHashMap<String, Object>();
}
{
    [ AddTableOptions(withOptions) ]
    {
        return TableClause.foldChanges(tableRef, withOptions);
    }
}

/** Parses a name component written by TableClause.encode(). */
TableClause TableClauseEof() :
{
    TableClause.Role role = TableClause.Role.READ;
    final String name;
    final SqlIdentifier function;
    final SqlNode tableRef;
    final Map<String, Object> withOptions = new LinkedHashMap<String, Object>();
}
{
    (
        [ <INTO> { role = TableClause.Role.WRITE; } ]
        name = Identifier() AddTableOptions(withOptions) <EOF> {
            return TableClause.create(name, role, withOptions);
        }
    |
        function = CompoundTableIdentifier()
        tableRef = ImplicitTableFunctionCallArgs(function)
        [ AddTableOptions(withOptions) ] <EOF> {
            return TableClause.readChanges(tableRef, withOptions);
        }
    )
}

/**
 * WITH '(' 'key' = value ( ',' 'key' = value )* ')'
 */
void AddTableOptions(Map<String, Object> withOptions) :
{
}
{
    <WITH> <LPAREN>
    AddTableOption(withOptions)
    ( <COMMA> AddTableOption(withOptions) )*
    <RPAREN>
}

void AddTableOption(Map<String, Object> withOptions) :
{
    final String key;
    final SqlParserPos keyPos;
    final SqlNode value;
}
{
    key = SimpleStringLiteral() { keyPos = getPos(); }
    <EQ>
    value = Expression(ExprContext.ACCEPT_NON_QUERY) {
        TableClause.addOption(withOptions, key, keyPos, value);
    }
}

// End parserImpls.ftl
