# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import unittest

from solrorbit.conversion import ppl


def sql(query, integers=()):
    return ppl.to_sql(query, integers)[0].replace("JJ_COLLECTION", "T")


class TestPplToSql(unittest.TestCase):
    """The statements are the ones the clickbench workload for Solr runs, which were compared with the answers of OpenSearch."""

    def test_a_count_with_a_filter(self):
        self.assertEqual("SELECT COUNT(*) FROM T WHERE AdvEngineID <> 0", sql("source = T | where AdvEngineID!=0 | stats count()"))

    def test_a_grouping_aliases_its_count_and_sorts_by_it(self):
        self.assertEqual("SELECT UserID, COUNT(*) AS c FROM T GROUP BY UserID ORDER BY c DESC LIMIT 10",
                         sql("source = T | stats count() by UserID | sort - `count()` | head 10"))

    def test_a_grouping_without_head_returns_every_group(self):
        self.assertNotIn("LIMIT", sql("source = T | where AdvEngineID!=0 | stats count() by AdvEngineID | sort - `count()`"))

    def test_the_empty_string_is_not_indexed(self):
        self.assertEqual("SELECT SearchPhrase, COUNT(*) AS c FROM T WHERE SearchPhrase IS NOT NULL GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
                         sql("source = T | where SearchPhrase != '' | stats count() as c by SearchPhrase | sort - c | head 10"))

    def test_distinct_count_and_like(self):
        self.assertEqual("SELECT SearchPhrase, COUNT(*) AS c, COUNT(DISTINCT UserID) FROM T WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' "
                         "GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
                         sql("source = T | where like(Title, '%Google%') and not like(URL, '%.google.%') | stats count() as c, dc(UserID) by SearchPhrase "
                             "| sort - c | head 10"))

    def test_avg_of_an_integer_field_is_cast(self):
        self.assertEqual("SELECT AVG(CAST(ResolutionWidth AS DOUBLE)) FROM T", sql("source = T | stats avg(ResolutionWidth)", {"ResolutionWidth"}))
        self.assertEqual("SELECT AVG(UserID) FROM T", sql("source = T | stats avg(UserID)", {"ResolutionWidth"}))

    def test_head_from_is_an_offset(self):
        self.assertTrue(sql("source = T | stats count() as p by URL | sort - p | head 10 from 1000").endswith("OFFSET 1000 FETCH NEXT 10 ROWS ONLY"))

    def test_a_timestamp_is_written_as_solr_reads_a_date(self):
        self.assertIn("'2023-01-01T00:00:00Z'", sql("source = T | where `@timestamp` >= '2023-01-01 00:00:00' | fields id | head 1"))

    def test_the_collection_template_is_kept_and_named_collection_name(self):
        collection, _ = ppl.statement("source = {{index_name | default('clickbench')}} | stats count()")
        self.assertEqual("{{collection_name | default('clickbench')}}", collection)
        path = ppl.path("source = {{index_name | default('clickbench')}} | stats count()")
        self.assertEqual("/solr/{{collection_name | default('clickbench')}}/sql?stmt=SELECT+COUNT%28%2A%29+FROM+{{collection_name | default('clickbench')}}", path)

    def test_what_has_no_form_is_refused_with_the_reason(self):
        for query, word in (("source = T | eval k = 1 | stats count() by k", "eval"),
                            ("source = T | stats avg(length(URL)) by CounterID", "avg(length(URL))"),
                            ("source = T | stats count() by span(EventTime, 1m)", "expression"),
                            ("source = T | join a b", "join")):
            with self.assertRaises(ppl.PplUntranslatable) as caught:
                sql(query)
            self.assertIn(word, str(caught.exception))


class TestStatementsTheHandlerNeedsSpecially(unittest.TestCase):
    def test_a_grouping_by_two_fields_runs_in_map_reduce_mode(self):
        path, _ = ppl.request("source = T | stats count() by UserID, SearchPhrase | head 10")
        self.assertTrue(path.endswith("&aggregationMode=map_reduce"))
        path, _ = ppl.request("source = T | stats count() by UserID | head 10")
        self.assertNotIn("aggregationMode", path)

    def test_a_sort_on_a_count_and_a_field_runs_in_map_reduce_mode(self):
        path, _ = ppl.request("source = T | stats count() as p by URL | sort - p, URL | head 10")
        self.assertTrue(path.endswith("&aggregationMode=map_reduce"))

    def test_a_map_reduce_grouping_without_head_has_a_limit_since_the_handler_returns_100_rows_without_one(self):
        path, _ = ppl.request("source = T | stats count() as count by a, b, c | sort - count")
        self.assertIn("aggregationMode=map_reduce", path)
        self.assertIn("LIMIT+100000", path)
        path, _ = ppl.request("source = T | stats count() by a | sort - c")
        self.assertNotIn("LIMIT", path)

    def test_a_group_key_of_an_integer_type_keeps_the_facet_mode(self):
        path, _ = ppl.request("source = T | stats count() by SearchEngineID, SearchPhrase | head 10", {"SearchEngineID"})
        self.assertNotIn("aggregationMode", path)

    def test_a_grouped_distinct_count_without_where_gets_one(self):
        self.assertEqual("SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM T WHERE RegionID IS NOT NULL GROUP BY RegionID ORDER BY u DESC LIMIT 10",
                         sql("source = T | stats dc(UserID) as u by RegionID | sort -u | head 10"))
        self.assertNotIn("IS NOT NULL", sql("source = T | stats dc(UserID) as u"))

    def test_an_offset_on_a_grouping_carries_the_note_about_the_defect(self):
        _, note = ppl.request("source = T | stats count() as p by URL | sort - p | head 10 from 1000")
        self.assertIn("drops OFFSET", note)
        self.assertIsNone(ppl.request("source = T | fields id | head 10 from 5")[1])


class TestWhatIsNotReadIsNotDropped(unittest.TestCase):
    def test_a_template_condition_held_in_the_query_is_refused_and_not_left_out_of_the_statement(self):
        for query in ("source = c {% if x %}| head 1{% endif %}", "source = c __J_0__ | head 1"):
            with self.assertRaises(ppl.PplUntranslatable) as caught:
                sql(query)
            self.assertIn("Jinja2", str(caught.exception))


class TestSelectionsAndAliases(unittest.TestCase):
    def test_every_field_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable) as caught:
            sql("source = T | head 10")
        self.assertIn("name the fields", str(caught.exception))

    def test_a_reserved_alias_is_quoted_in_the_sort_too(self):
        self.assertEqual("SELECT client_ip, COUNT(*) AS `count` FROM T GROUP BY client_ip ORDER BY `count` DESC",
                         sql("source = T | stats count() as count by client_ip | sort - count"))


class TestFieldsNamedWithAnAt(unittest.TestCase):
    def test_such_a_field_in_a_selection_sort_or_aggregate_is_refused(self):
        for query in ("source = T | fields `@timestamp` | head 5",
                      "source = T | where a = 1 | sort `@timestamp`, trace_id | fields request_url | head 5",
                      "source = T | stats min(`@timestamp`) as first by client_ip"):
            with self.assertRaises(ppl.PplUntranslatable) as caught:
                sql(query)
            self.assertIn("starts with @", str(caught.exception))

    def test_in_a_filter_only_it_is_kept(self):
        self.assertEqual("SELECT COUNT(*) FROM T WHERE `@timestamp` >= '2023-01-01T00:00:00Z'",
                         sql("source = T | where `@timestamp` >= '2023-01-01 00:00:00' | stats count()"))


class TestNoModeRunsIt(unittest.TestCase):
    def test_an_integer_key_with_a_sort_on_several_keys_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.to_sql("source = T | stats count() as c by elb_status_code, type | sort - c, type", {"elb_status_code"})
        ppl.to_sql("source = T | stats count() as c by elb_status_code, type | sort - c", {"elb_status_code"})
