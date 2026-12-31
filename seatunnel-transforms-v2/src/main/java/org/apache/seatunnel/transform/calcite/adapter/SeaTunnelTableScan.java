/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.transform.calcite.adapter;

import org.apache.seatunnel.shade.org.apache.calcite.adapter.enumerable.EnumerableRelImplementor;
import org.apache.seatunnel.shade.org.apache.calcite.adapter.enumerable.EnumerableTableScan;
import org.apache.seatunnel.shade.org.apache.calcite.adapter.enumerable.JavaRowFormat;
import org.apache.seatunnel.shade.org.apache.calcite.adapter.enumerable.PhysTypeImpl;
import org.apache.seatunnel.shade.org.apache.calcite.linq4j.tree.Blocks;
import org.apache.seatunnel.shade.org.apache.calcite.plan.RelOptCluster;
import org.apache.seatunnel.shade.org.apache.calcite.plan.RelOptTable;
import org.apache.seatunnel.shade.org.apache.calcite.plan.RelTraitSet;
import org.apache.seatunnel.shade.org.apache.calcite.rel.RelNode;

import java.util.List;

/**
 * Scan of a {@link SeaTunnelScannableTable} that hands its rows to the query as they are.
 *
 * <p>For a table with an ARRAY column, {@link EnumerableTableScan} copies every row and converts
 * the elements of an ARRAY of ROW from Java records to lists. The code it generates for that does
 * not compile for {@code Object[]} rows, and the elements are not Java records here.
 */
class SeaTunnelTableScan extends EnumerableTableScan {

    SeaTunnelTableScan(RelOptCluster cluster, RelTraitSet traitSet, RelOptTable table) {
        super(cluster, traitSet, table, Object[].class);
    }

    @Override
    public RelNode copy(RelTraitSet traitSet, List<RelNode> inputs) {
        return new SeaTunnelTableScan(getCluster(), traitSet, table);
    }

    @Override
    public Result implement(EnumerableRelImplementor implementor, Prefer pref) {
        if (getRowType().getFieldCount() == 1) {
            // A single column is passed on as the bare value, which needs no conversion.
            return super.implement(implementor, pref);
        }
        return implementor.result(
                PhysTypeImpl.of(implementor.getTypeFactory(), getRowType(), JavaRowFormat.ARRAY),
                Blocks.toBlock(table.getExpression(Object[].class)));
    }
}
