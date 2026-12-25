## Apply generated DDL to the target database

### Command: apply
The apply command compares the current database state with the model defined in your Rosetta project. It generates the necessary DDL to align the database with the model and applies the changes to the database. If the git_auto_commit setting in main.conf is set to true, Rosetta will also automatically commit and push the updated model to the associated Git repository.

    rosetta [-c, --config CONFIG_FILE] apply [-h, --help] [-s, --source CONNECTION_NAME] [-m, --model MODEL_FILE] [--safe-mode] [--dry-run]

Parameter | Description
--- | ---
-h, --help | Show the help message and exit.
-c, --config CONFIG_FILE | YAML config file.  If none is supplied it will use main.conf in the current directory if it exists.
-s, --source CONNECTION_NAME | The source connection is used to specify which models and connection to use.
-m, --model MODEL_FILE (Optional) | The model file to use for apply. Default is `model.yaml`
--safe-mode (Optional) | Change nothing when a table, view, column or foreign key would be dropped, whatever `safeMode` the model says. The command then ends with an error that says so.
--dry-run (Optional) | Print the statements that would be run and change nothing.

##### Looking before applying
`apply` makes the database match the model: a table of the database that is in a schema of the model but not in the model itself is dropped, and so is a column the model does not have. Two options keep that from happening by surprise:

- `--dry-run` prints what would be done. The first line says how many changes there are and how many of them drop something, the statements follow:

      Changes: 3, drops: 1
      DROP TABLE IF EXISTS "shop"."old_orders";
      CREATE TABLE "shop"."customer"("id" integer NOT NULL, PRIMARY KEY ("id"));

- `--safe-mode` refuses the whole run when at least one change drops something. It does the same as `safeMode: true` in the model, without editing the model, and ends with an error instead of only a message, so a script notices.


Example:

Actual Database (Current State)
```yaml
---
safeMode: false
databaseType: "mysql"
operationLevel: database
tables:
  - name: "actor"
    type: "TABLE"
    columns:
      - name: "actor_id"
        typeName: "SMALLINT UNSIGNED"
        ordinalPosition: 0
        primaryKeySequenceId: 1
        columnDisplaySize: 5
        scale: 0
        precision: 5
        nullable: false
        primaryKey: true
        autoincrement: false
        tests:
          assertion:
            - operator: '='
              value: 16
              expected: 1
```

Expected Database (Target State)
```yaml
---
safeMode: false
databaseType: "mysql"
operationLevel: database
tables:
  - name: "actor"
    type: "TABLE"
    columns:
      - name: "actor_id"
        typeName: "SMALLINT UNSIGNED"
        ordinalPosition: 0
        primaryKeySequenceId: 1
        columnDisplaySize: 5
        scale: 0
        precision: 5
        nullable: false
        primaryKey: true
        autoincrement: false
        tests:
          assertion:
            - operator: '='
              value: 16
              expected: 1
      - name: "first_name"
        typeName: "VARCHAR"
        ordinalPosition: 0
        primaryKeySequenceId: 0
        columnDisplaySize: 45
        scale: 0
        precision: 45
        nullable: false
        primaryKey: false
        autoincrement: false
        tests:
          assertion:
            - operator: '!='
              value: 'Michael'
              expected: 1
```

The apply command detects that the first_name column is missing in the actual database. It generates a DDL statement to alter the actor table and add the first_name column.

**Outputs**:
- A snapshot of the updated database schema is saved in the source directory.
- The executed DDL is logged for reference.