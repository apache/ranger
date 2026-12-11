/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ranger.authorization.presto.authorizer;

import io.prestosql.spi.connector.CatalogSchemaName;
import io.prestosql.spi.connector.CatalogSchemaRoutineName;
import io.prestosql.spi.connector.CatalogSchemaTableName;
import io.prestosql.spi.connector.SchemaTableName;
import io.prestosql.spi.security.AccessDeniedException;
import io.prestosql.spi.security.Identity;
import io.prestosql.spi.security.PrestoPrincipal;
import io.prestosql.spi.security.SystemSecurityContext;
import io.prestosql.spi.security.ViewExpression;
import io.prestosql.spi.type.VarcharType;
import org.apache.hadoop.thirdparty.com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import javax.security.auth.kerberos.KerberosPrincipal;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.prestosql.spi.security.PrincipalType.USER;
import static io.prestosql.spi.security.Privilege.SELECT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class RangerSystemAccessControlTest {
    private static final Identity alice                = Identity.ofUser("alice");
    private static final Identity admin                = Identity.ofUser("admin");
    //private static final Identity aliceWithGroups = Identity.from(alice).withGroups(new HashSet(Arrays.asList("users", "friends"))).build();
    //private static final Identity kerberosValidAlice = Identity.from(alice).withPrincipal(new KerberosPrincipal("alice/example.com@EXAMPLE.COM")).build();
    //private static final Identity kerberosValidNonAsciiUser = Identity.forUser("\u0194\u0194\u0194").withPrincipal(new KerberosPrincipal("\u0194\u0194\u0194/example.com@EXAMPLE.COM")).build();
    private static final Identity kerberosInvalidAlice = Identity.from(alice).withPrincipal(new KerberosPrincipal("mallory/example.com@EXAMPLE.COM")).build();
    private static final Identity bob                  = Identity.ofUser("bob");
    private static final Set<String>            allCatalogs  = ImmutableSet.of("open-to-all", "all-allowed", "alice-catalog");
    //private static final Identity nonAsciiUser = Identity.ofUser("\u0194\u0194\u0194");
    private static final Set<String>            queryOwners  = ImmutableSet.of("bob", "alice", "frank");
    private static final String                 aliceCatalog = "alice-catalog";
    private static final CatalogSchemaName      aliceSchema  = new CatalogSchemaName("alice-catalog", "schema");
    private static final CatalogSchemaTableName aliceTable   = new CatalogSchemaTableName("alice-catalog", "schema", "table");
    private static final CatalogSchemaTableName aliceView    = new CatalogSchemaTableName("alice-catalog", "schema", "view");
    private static final CatalogSchemaRoutineName aliceProcedure = new CatalogSchemaRoutineName("alice-catalog", "schema", "procedure");
    private static final String                   functionName   = new String("function");
    static RangerSystemAccessControl accessControlManager;

    @BeforeAll
    public static void setUpBeforeClass() throws Exception {
        Map<String, String> config = new HashMap<>();
        accessControlManager = new RangerSystemAccessControl(config);
    }

    @Test
    @SuppressWarnings("PMD")
    public void testCanSetUserOperations() {
        try {
            accessControlManager.checkCanImpersonateUser(context(alice), bob.getUser());
            throw new AssertionError("expected AccessDeniedExeption");
        } catch (AccessDeniedException expected) {
        }

        accessControlManager.checkCanImpersonateUser(context(admin), bob.getUser());

        try {
            accessControlManager.checkCanImpersonateUser(context(kerberosInvalidAlice), bob.getUser());
            throw new AssertionError("expected AccessDeniedExeption");
        } catch (AccessDeniedException expected) {
        }
    }

    @Test
    public void testCatalogOperations() {
        assertEquals(accessControlManager.filterCatalogs(context(alice), allCatalogs), allCatalogs);
        Set<String> bobCatalogs = ImmutableSet.of("open-to-all", "all-allowed");
        assertEquals(accessControlManager.filterCatalogs(context(bob), allCatalogs), bobCatalogs);
        //Set<String> nonAsciiUserCatalogs = ImmutableSet.of("open-to-all", "all-allowed", "\u0200\u0200\u0200");
        //assertEquals(accessControlManager.filterCatalogs(context(nonAsciiUser), allCatalogs), nonAsciiUserCatalogs);
    }

    @Test
    @SuppressWarnings("PMD")
    public void testSchemaOperations() {
        Set<String> aliceSchemas = ImmutableSet.of("schema");
        assertEquals(accessControlManager.filterSchemas(context(alice), aliceCatalog, aliceSchemas), aliceSchemas);
        assertEquals(accessControlManager.filterSchemas(context(bob), "alice-catalog", aliceSchemas), ImmutableSet.of());

        accessControlManager.checkCanCreateSchema(context(alice), aliceSchema);
        accessControlManager.checkCanDropSchema(context(alice), aliceSchema);
        accessControlManager.checkCanRenameSchema(context(alice), aliceSchema, "new-schema");
        accessControlManager.checkCanShowSchemas(context(alice), aliceCatalog);

        try {
            accessControlManager.checkCanCreateSchema(context(bob), aliceSchema);
        } catch (AccessDeniedException expected) {
        }

        accessControlManager.checkCanSetSchemaAuthorization(context(alice), aliceSchema, new PrestoPrincipal(USER, "principal"));
        accessControlManager.checkCanShowCreateSchema(context(alice), aliceSchema);
    }

    @Test
    @SuppressWarnings("PMD")
    public void testTableOperations() {
        Set<SchemaTableName> aliceTables = ImmutableSet.of(new SchemaTableName("schema", "table"));
        assertEquals(accessControlManager.filterTables(context(alice), aliceCatalog, aliceTables), aliceTables);
        assertEquals(accessControlManager.filterTables(context(bob), "alice-catalog", aliceTables), ImmutableSet.of());

        accessControlManager.checkCanCreateTable(context(alice), aliceTable);
        accessControlManager.checkCanDropTable(context(alice), aliceTable);
        accessControlManager.checkCanSelectFromColumns(context(alice), aliceTable, ImmutableSet.of());
        accessControlManager.checkCanInsertIntoTable(context(alice), aliceTable);
        accessControlManager.checkCanDeleteFromTable(context(alice), aliceTable);
        accessControlManager.checkCanRenameColumn(context(alice), aliceTable);

        try {
            accessControlManager.checkCanCreateTable(context(bob), aliceTable);
        } catch (AccessDeniedException expected) {
        }
    }

    @Test
    @SuppressWarnings("PMD")
    public void testViewOperations() {
        accessControlManager.checkCanCreateView(context(alice), aliceView);
        accessControlManager.checkCanDropView(context(alice), aliceView);
        accessControlManager.checkCanSelectFromColumns(context(alice), aliceView, ImmutableSet.of());
        accessControlManager.checkCanCreateViewWithSelectFromColumns(context(alice), aliceTable, ImmutableSet.of());
        accessControlManager.checkCanCreateViewWithSelectFromColumns(context(alice), aliceView, ImmutableSet.of());
        accessControlManager.checkCanSetCatalogSessionProperty(context(alice), aliceCatalog, "property");
        accessControlManager.checkCanGrantTablePrivilege(context(alice), SELECT, aliceTable, new PrestoPrincipal(USER, "grantee"), true);
        accessControlManager.checkCanRevokeTablePrivilege(context(alice), SELECT, aliceTable, new PrestoPrincipal(USER, "revokee"), true);

        try {
            accessControlManager.checkCanCreateView(context(bob), aliceView);
        } catch (AccessDeniedException expected) {
        }
    }

    @Test
    @SuppressWarnings("PMD")
    public void testMisc() {
        assertEquals(accessControlManager.filterViewQueryOwnedBy(context(alice), queryOwners), queryOwners);

        // check {type} / {col} replacement
        final VarcharType varcharType = VarcharType.createVarcharType(20);

        Optional<ViewExpression> ret = accessControlManager.getColumnMask(context(alice), aliceTable, "cast_me", varcharType);
        assertNotNull(ret.get());
        assertEquals(ret.get().getExpression(), "cast cast_me as varchar(20)");

        ret = accessControlManager.getColumnMask(context(alice), aliceTable, "do-not-cast-me", varcharType);
        assertFalse(ret.isPresent());

        ret = accessControlManager.getRowFilter(context(alice), aliceTable);
        assertFalse(ret.isPresent());

        accessControlManager.checkCanExecuteFunction(context(alice), functionName);
        accessControlManager.checkCanGrantExecuteFunctionPrivilege(context(alice), functionName, new PrestoPrincipal(USER, "grantee"), true);
        accessControlManager.checkCanExecuteProcedure(context(alice), aliceProcedure);
    }

    @Test
    @SuppressWarnings("PMD")
    public void testSelectFromColumnsWithColumnOnlyGrant() {
        Identity carol = Identity.ofUser("carol");

        // carol has SELECT on alice-catalog.schema.table.id only
        accessControlManager.checkCanSelectFromColumns(context(carol), aliceTable, ImmutableSet.of("id"));

        // empty column set (SELECT COUNT(*)) should be authorized by the column grant
        accessControlManager.checkCanSelectFromColumns(context(carol), aliceTable, ImmutableSet.of());

        try {
            accessControlManager.checkCanSelectFromColumns(context(carol), aliceTable, ImmutableSet.of("ssn"));
            throw new AssertionError("expected AccessDeniedExeption");
        } catch (AccessDeniedException expected) {
        }

        // dave has SELECT on id and a deny on ssn; the column deny must not block COUNT(*)
        accessControlManager.checkCanSelectFromColumns(context(Identity.ofUser("dave")), aliceTable, ImmutableSet.of());

        // erin has SELECT on id but a deny on the table; the table deny must still block COUNT(*)
        try {
            accessControlManager.checkCanSelectFromColumns(context(Identity.ofUser("erin")), aliceTable, ImmutableSet.of());
            throw new AssertionError("expected AccessDeniedExeption");
        } catch (AccessDeniedException expected) {
        }

        // frank has both an allow and a deny on ssn; he cannot read ssn, but the
        // empty-column check only looks for an allow on some column, so COUNT(*) passes
        try {
            accessControlManager.checkCanSelectFromColumns(context(Identity.ofUser("frank")), aliceTable, ImmutableSet.of("ssn"));
            throw new AssertionError("expected AccessDeniedExeption");
        } catch (AccessDeniedException expected) {
        }

        accessControlManager.checkCanSelectFromColumns(context(Identity.ofUser("frank")), aliceTable, ImmutableSet.of());
    }

    private SystemSecurityContext context(Identity id) {
        return new SystemSecurityContext(id, Optional.empty());
    }
}
