// Package pgstore keeps the entities of leanflow workflows in PostgreSQL and runs them: a Store is a definition's
// workflow.Entity over the shared table workflow_entities, and a Driver leases the entities that are due and runs them
// through their workflows, so that no entity runs in two places at once and none is lost when a process dies.
//
// The table is created by the migrations in Migrations, which the application applies with its own migrations.
package pgstore

import "embed"

// Migrations holds the up and down migrations of the table workflow_entities, in golang-migrate's file naming.
//
//go:embed migrations/*.sql
var Migrations embed.FS
