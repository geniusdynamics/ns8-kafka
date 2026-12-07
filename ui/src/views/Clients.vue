<!--
  Copyright (C) 2026 Genius Dynamics
  SPDX-License-Identifier: GPL-3.0-or-later
-->
<template>
  <cv-grid fullWidth>
    <cv-row>
      <cv-column class="page-title">
        <h2>{{ $t("clients.title") }}</h2>
      </cv-column>
    </cv-row>
    <cv-row>
      <cv-column>
        <p class="mg-bottom">{{ $t("clients.description") }}</p>
      </cv-column>
    </cv-row>
    <cv-row v-if="error.read">
      <cv-column>
        <NsInlineNotification
          kind="error"
          :title="$t('action.list-clients')"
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
          <NsEmptyState v-else-if="!items.length" :title="$t('clients.empty')">
            <template #description>{{
              $t("clients.empty_description")
            }}</template>
          </NsEmptyState>
          <cv-structured-list v-else>
            <template slot="headings">
              <cv-structured-list-heading
                v-for="column in columns"
                :key="column"
                >{{ $t("clients." + column) }}</cv-structured-list-heading
              >
            </template>
            <template slot="items">
              <cv-structured-list-item
                v-for="item in items"
                :key="item.client_id"
              >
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
  name: "Clients",
  mixins: [
    TaskService,
    QueryParamService,
    IconService,
    UtilService,
    PageTitleService,
  ],
  pageTitle() {
    return this.$t("clients.title") + " - " + this.appName;
  },
  data() {
    return {
      q: {
        page: "clients",
      },
      urlCheckInterval: null,
      items: [],
      columns: ["client_id", "username", "produce", "consume", "group_prefix"],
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
      const value = item[column];
      if (Array.isArray(value)) {
        return value.length ? value.join(", ") : "-";
      }
      return value || "-";
    },
    async read() {
      this.loading.read = true;
      this.error.read = "";
      const taskAction = "list-clients";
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
          this.items = taskResult.output.clients;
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
