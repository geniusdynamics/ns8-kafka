<!--
  Copyright (C) 2026 Genius Dynamics
  SPDX-License-Identifier: GPL-3.0-or-later
-->
<template>
  <cv-grid fullWidth>
    <cv-row>
      <cv-column class="page-title">
        <h2>{{ $t("topics.title") }}</h2>
      </cv-column>
    </cv-row>
    <cv-row>
      <cv-column>
        <p class="mg-bottom">{{ $t("topics.description") }}</p>
      </cv-column>
    </cv-row>
    <cv-row v-if="error.read">
      <cv-column>
        <NsInlineNotification
          kind="error"
          :title="$t('action.list-topics')"
          :description="error.read"
          :showCloseButton="false"
        />
      </cv-column>
    </cv-row>
    <cv-row>
      <cv-column>
        <cv-tile light>
          <cv-skeleton-text
            v-if="loading.read"
            :paragraph="true"
            :line-count="5"
          ></cv-skeleton-text>
          <NsEmptyState v-else-if="!items.length" :title="$t('topics.empty')">
            <template #description>{{
              $t("topics.empty_description")
            }}</template>
          </NsEmptyState>
          <cv-structured-list v-else>
            <template slot="headings">
              <cv-structured-list-heading
                v-for="column in columns"
                :key="column"
                >{{ $t("topics." + column) }}</cv-structured-list-heading
              >
            </template>
            <template slot="items">
              <cv-structured-list-item v-for="item in items" :key="item.name">
                <cv-structured-list-data
                  v-for="column in columns"
                  :key="column"
                  class="break-word"
                  >{{ format(item, column) }}</cv-structured-list-data
                >
              </cv-structured-list-item>
            </template>
          </cv-structured-list>
        </cv-tile>
      </cv-column>
    </cv-row>
  </cv-grid>
</template>

<script>
import to from "await-to-js";
import { mapState } from "vuex";
import {
  QueryParamService,
  TaskService,
  IconService,
  UtilService,
  PageTitleService,
} from "@nethserver/ns8-ui-lib";

export default {
  name: "Topics",
  mixins: [
    TaskService,
    QueryParamService,
    IconService,
    UtilService,
    PageTitleService,
  ],
  pageTitle() {
    return this.$t("topics.title") + " - " + this.appName;
  },
  data() {
    return {
      q: {
        page: "topics",
      },
      urlCheckInterval: null,
      items: [],
      columns: ["name", "partitions", "replication_factor", "retention_hours"],
      loading: { read: false },
      error: { read: "" },
    };
  },
  computed: {
    ...mapState(["instanceName", "core", "appName"]),
  },
  beforeRouteEnter(to, from, next) {
    next((vm) => {
      vm.watchQueryData(vm);
      vm.urlCheckInterval = vm.initUrlBindingForApp(vm, vm.q.page);
    });
  },
  beforeRouteLeave(to, from, next) {
    clearInterval(this.urlCheckInterval);
    next();
  },
  created() {
    this.read();
  },
  methods: {
    format(item, column) {
      if (column === "retention_hours") {
        return item.retention_hours < 0
          ? this.$t("topics.unlimited")
          : this.$tc("topics.hours", item.retention_hours, {
              count: item.retention_hours,
            });
      }
      return item[column];
    },
    async read() {
      this.loading.read = true;
      this.error.read = "";
      const taskAction = "list-topics";
      const eventId = this.getUuid();
      this.core.$root.$once(
        `${taskAction}-aborted-${eventId}`,
        (taskResult, taskContext) => {
          console.error(`${taskContext.action} aborted`, taskResult);
          this.error.read = this.$t("error.generic_error");
          this.loading.read = false;
        }
      );
      this.core.$root.$once(
        `${taskAction}-completed-${eventId}`,
        (taskContext, taskResult) => {
          this.items = taskResult.output.topics;
          if (taskResult.output.error) {
            this.error.read = this.$t("topics." + taskResult.output.error);
          }
          this.loading.read = false;
        }
      );
      const res = await to(
        this.createModuleTaskForApp(this.instanceName, {
          action: taskAction,
          extra: {
            title: this.$t("action." + taskAction),
            isNotificationHidden: true,
            eventId,
          },
        })
      );
      const err = res[0];
      if (err) {
        console.error(`error creating task ${taskAction}`, err);
        this.error.read = this.getErrorMessage(err);
        this.loading.read = false;
      }
    },
  },
};
</script>

<style scoped lang="scss">
@import "../styles/carbon-utils";

.mg-bottom {
  margin-bottom: $spacing-05;
}

.break-word {
  word-wrap: break-word;
  max-width: 30vw;
}
</style>
