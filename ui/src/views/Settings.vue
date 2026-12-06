<!--
  Copyright (C) 2022 Nethesis S.r.l.
  Copyright (C) 2026 Genius Dynamics
  SPDX-License-Identifier: GPL-3.0-or-later
-->
<template>
  <cv-grid fullWidth>
    <cv-row>
      <cv-column class="page-title">
        <h2>{{ $t("settings.title") }}</h2>
      </cv-column>
    </cv-row>
    <cv-row v-if="error.getConfiguration">
      <cv-column>
        <NsInlineNotification
          kind="error"
          :title="$t('action.get-configuration')"
          :description="error.getConfiguration"
          :showCloseButton="false"
        />
      </cv-column>
    </cv-row>
    <cv-row>
      <cv-column>
        <cv-tile light>
          <cv-skeleton-text
            v-if="loading.getConfiguration"
            :paragraph="true"
            :line-count="10"
          ></cv-skeleton-text>
          <cv-form v-else @submit.prevent="configureModule">
            <!-- broker -->
            <h4 class="mg-bottom">{{ $t("settings.broker") }}</h4>
            <NsTextInput
              v-model.trim="form.retention_hours"
              type="number"
              min="1"
              :label="$t('settings.retention_hours')"
              :helper-text="$t('settings.retention_hours_helper')"
              :invalid-message="$t(error.retention_hours)"
              :disabled="isFormDisabled"
              ref="retention_hours"
              class="maxwidth"
            />
            <NsTextInput
              v-model.trim="form.heap_mb"
              type="number"
              min="256"
              :label="$t('settings.heap_mb')"
              :helper-text="$t('settings.heap_mb_helper')"
              :invalid-message="$t(error.heap_mb)"
              :disabled="isFormDisabled"
              ref="heap_mb"
              class="maxwidth mg-bottom"
            />
            <!-- dashboard -->
            <h4 class="mg-bottom">{{ $t("settings.dashboard") }}</h4>
            <p class="description">
              {{ $t("settings.dashboard_description") }}
            </p>
            <NsToggle
              value="uiEnabled"
              :label="$t('settings.ui_enabled')"
              v-model="form.ui_enabled"
              :disabled="isFormDisabled"
              class="mg-bottom"
            >
              <template slot="text-left">{{
                $t("settings.disabled")
              }}</template>
              <template slot="text-right">{{
                $t("settings.enabled")
              }}</template>
            </NsToggle>
            <template v-if="form.ui_enabled">
              <NsTextInput
                v-model.trim="form.ui_host"
                :label="$t('settings.ui_host')"
                placeholder="kafka.example.org"
                :invalid-message="$t(error.ui_host)"
                :disabled="isFormDisabled"
                ref="ui_host"
                class="maxwidth"
              />
              <NsToggle
                value="uiLetsEncrypt"
                :label="core.$t('apps_lets_encrypt.request_https_certificate')"
                v-model="form.ui_lets_encrypt"
                :disabled="isFormDisabled"
              >
                <template slot="text-left">{{
                  $t("settings.disabled")
                }}</template>
                <template slot="text-right">{{
                  $t("settings.enabled")
                }}</template>
              </NsToggle>
              <NsToggle
                value="uiHttp2https"
                :label="$t('settings.http_to_https')"
                v-model="form.ui_http2https"
                :disabled="isFormDisabled"
              >
                <template slot="text-left">{{
                  $t("settings.disabled")
                }}</template>
                <template slot="text-right">{{
                  $t("settings.enabled")
                }}</template>
              </NsToggle>
              <NsComboBox
                v-model="form.oidc_provider"
                :title="$t('settings.oidc_provider')"
                :label="$t('settings.choose')"
                :options="oidcProviderOptions"
                :auto-highlight="true"
                :invalid-message="$t(error.oidc_provider)"
                :disabled="isFormDisabled"
                ref="oidc_provider"
                class="maxwidth"
              />
              <template v-if="form.oidc_provider === 'manual'">
                <NsTextInput
                  v-model.trim="form.oidc_issuer"
                  :label="$t('settings.oidc_issuer')"
                  placeholder="https://sso.example.org/realms/main"
                  :invalid-message="$t(error.oidc_issuer)"
                  :disabled="isFormDisabled"
                  ref="oidc_issuer"
                  class="maxwidth"
                />
                <NsTextInput
                  v-model.trim="form.oidc_client_id"
                  :label="$t('settings.oidc_client_id')"
                  :invalid-message="$t(error.oidc_client_id)"
                  :disabled="isFormDisabled"
                  ref="oidc_client_id"
                  class="maxwidth"
                />
                <NsTextInput
                  v-model="oidcClientSecret"
                  type="password"
                  :label="$t('settings.oidc_client_secret')"
                  :helper-text="
                    oidcClientSecretSet
                      ? $t('settings.oidc_client_secret_keep')
                      : ''
                  "
                  :invalid-message="$t(error.oidc_client_secret)"
                  :disabled="isFormDisabled"
                  ref="oidc_client_secret"
                  class="maxwidth"
                />
              </template>
              <NsComboBox
                v-else-if="form.oidc_provider"
                v-model="form.oidc_domain"
                :title="$t('settings.oidc_domain')"
                :label="$t('settings.choose')"
                :options="toOptions(userDomains)"
                :auto-highlight="true"
                :invalid-message="$t(error.oidc_domain)"
                :disabled="isFormDisabled"
                ref="oidc_domain"
                class="maxwidth"
              />
              <NsTextInput
                v-model.trim="form.oidc_allowed_groups"
                :label="$t('settings.oidc_allowed_groups')"
                :helper-text="$t('settings.oidc_allowed_groups_helper')"
                :invalid-message="$t(error.oidc_allowed_groups)"
                :disabled="isFormDisabled"
                ref="oidc_allowed_groups"
                class="maxwidth"
              />
              <NsInlineNotification
                v-if="form.ui_host"
                kind="info"
                :title="$t('settings.redirect_uri')"
                :description="redirectUri"
                :showCloseButton="false"
                class="maxwidth"
              />
            </template>
            <!-- bridge -->
            <h4 class="mg-bottom mg-top">{{ $t("settings.bridge") }}</h4>
            <p class="description">{{ $t("settings.bridge_description") }}</p>
            <NsToggle
              value="bridgeEnabled"
              :label="$t('settings.bridge_enabled')"
              v-model="form.bridge.enabled"
              :disabled="isFormDisabled"
              class="mg-bottom"
            >
              <template slot="text-left">{{
                $t("settings.disabled")
              }}</template>
              <template slot="text-right">{{
                $t("settings.enabled")
              }}</template>
            </NsToggle>
            <template v-if="form.bridge.enabled">
              <NsComboBox
                v-model="form.bridge.nats_module"
                :title="$t('settings.bridge_nats_module')"
                :label="$t('settings.choose')"
                :options="toOptions(natsModules)"
                :auto-highlight="true"
                :invalid-message="$t(error.bridge_nats_module)"
                :disabled="isFormDisabled"
                ref="bridge_nats_module"
                class="maxwidth"
              />
              <NsTextInput
                v-model.trim="form.bridge.subjects"
                :label="$t('settings.bridge_subjects')"
                placeholder="kumomta.kumomta1.>"
                :helper-text="$t('settings.comma_separated')"
                :invalid-message="$t(error.bridge_subjects)"
                :disabled="isFormDisabled"
                ref="bridge_subjects"
                class="maxwidth"
              />
              <NsTextInput
                v-model.trim="form.bridge.stream"
                :label="$t('settings.bridge_stream')"
                placeholder="KUMOMTA_KUMOMTA1"
                :invalid-message="$t(error.bridge_stream)"
                :disabled="isFormDisabled"
                ref="bridge_stream"
                class="maxwidth"
              />
              <NsTextInput
                v-model.trim="form.bridge.topic"
                :label="$t('settings.bridge_topic')"
                :invalid-message="$t(error.bridge_topic)"
                :disabled="isFormDisabled"
                ref="bridge_topic"
                class="maxwidth"
              />
              <NsTextInput
                v-model.trim="form.bridge.partitions"
                type="number"
                min="1"
                :label="$t('settings.partitions')"
                :disabled="isFormDisabled"
                class="maxwidth"
              />
              <NsTextInput
                v-model.trim="form.bridge.retention_hours"
                type="number"
                min="1"
                :label="$t('settings.topic_retention_hours')"
                :disabled="isFormDisabled"
                class="maxwidth"
              />
            </template>
            <!-- archive -->
            <h4 class="mg-bottom mg-top">{{ $t("settings.archive") }}</h4>
            <p class="description">{{ $t("settings.archive_description") }}</p>
            <NsToggle
              value="archiveEnabled"
              :label="$t('settings.archive_enabled')"
              v-model="form.archive.enabled"
              :disabled="isFormDisabled"
              class="mg-bottom"
            >
              <template slot="text-left">{{
                $t("settings.disabled")
              }}</template>
              <template slot="text-right">{{
                $t("settings.enabled")
              }}</template>
            </NsToggle>
            <template v-if="form.archive.enabled">
              <NsComboBox
                v-model="form.archive.s3_module"
                :title="$t('settings.archive_s3_module')"
                :label="$t('settings.choose')"
                :options="toOptions(s3Modules)"
                :auto-highlight="true"
                :invalid-message="$t(error.archive_s3_module)"
                :disabled="isFormDisabled"
                ref="archive_s3_module"
                class="maxwidth"
              />
              <NsTextInput
                v-model.trim="form.archive.bucket"
                :label="$t('settings.archive_bucket')"
                :invalid-message="$t(error.archive_bucket)"
                :disabled="isFormDisabled"
                ref="archive_bucket"
                class="maxwidth"
              />
              <NsTextInput
                v-model.trim="form.archive.topics"
                :label="$t('settings.archive_topics')"
                :helper-text="$t('settings.comma_separated')"
                :invalid-message="$t(error.archive_topics)"
                :disabled="isFormDisabled"
                ref="archive_topics"
                class="maxwidth"
              />
              <NsTextInput
                v-model.trim="form.archive.batch_count"
                type="number"
                min="1"
                :label="$t('settings.archive_batch_count')"
                :disabled="isFormDisabled"
                class="maxwidth"
              />
              <NsTextInput
                v-model.trim="form.archive.batch_period_minutes"
                type="number"
                min="1"
                :label="$t('settings.archive_batch_period_minutes')"
                :disabled="isFormDisabled"
                class="maxwidth"
              />
            </template>
            <NsInlineNotification
              v-if="error.configureModule"
              kind="error"
              :title="$t('action.configure-module')"
              :description="error.configureModule"
              :showCloseButton="false"
            />
            <NsButton
              kind="primary"
              :icon="Save20"
              :loading="loading.configureModule"
              :disabled="isFormDisabled"
              class="mg-top"
              >{{ $t("settings.save") }}</NsButton
            >
          </cv-form>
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
  UtilService,
  TaskService,
  IconService,
  PageTitleService,
} from "@nethserver/ns8-ui-lib";

const splitList = (value) =>
  String(value || "")
    .split(",")
    .map((item) => item.trim())
    .filter((item) => item);

export default {
  name: "Settings",
  mixins: [
    TaskService,
    IconService,
    UtilService,
    QueryParamService,
    PageTitleService,
  ],
  pageTitle() {
    return this.$t("settings.title") + " - " + this.appName;
  },
  data() {
    return {
      q: {
        page: "settings",
      },
      urlCheckInterval: null,
      form: {
        retention_hours: "168",
        heap_mb: "512",
        ui_enabled: false,
        ui_host: "",
        ui_http2https: true,
        ui_lets_encrypt: false,
        oidc_provider: "",
        oidc_domain: "",
        oidc_issuer: "",
        oidc_client_id: "",
        oidc_allowed_groups: "",
        bridge: {
          enabled: false,
          nats_module: "",
          subjects: "",
          stream: "",
          topic: "kumomta.logs",
          partitions: "3",
          retention_hours: "720",
        },
        archive: {
          enabled: false,
          s3_module: "",
          bucket: "kumomta-logs",
          topics: "kumomta.logs",
          batch_count: "50000",
          batch_period_minutes: "5",
        },
      },
      oidcClientSecret: "",
      oidcClientSecretSet: false,
      oidcProviders: [],
      userDomains: [],
      natsModules: [],
      s3Modules: [],
      loading: {
        getConfiguration: false,
        configureModule: false,
      },
      error: {
        getConfiguration: "",
        configureModule: "",
        retention_hours: "",
        heap_mb: "",
        ui_host: "",
        oidc_provider: "",
        oidc_domain: "",
        oidc_issuer: "",
        oidc_client_id: "",
        oidc_client_secret: "",
        oidc_allowed_groups: "",
        bridge_nats_module: "",
        bridge_subjects: "",
        bridge_stream: "",
        bridge_topic: "",
        archive_s3_module: "",
        archive_bucket: "",
        archive_topics: "",
      },
    };
  },
  computed: {
    ...mapState(["instanceName", "core", "appName"]),
    isFormDisabled() {
      return this.loading.getConfiguration || this.loading.configureModule;
    },
    oidcProviderOptions() {
      const options = this.toOptions(this.oidcProviders);
      options.push({
        name: "manual",
        value: "manual",
        label: this.$t("settings.oidc_manual"),
      });
      return options;
    },
    redirectUri() {
      return `https://${this.form.ui_host}/login/oauth2/code/ns8`;
    },
  },
  created() {
    this.getConfiguration();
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
  methods: {
    toOptions(list) {
      return (list || []).map((item) => ({
        name: item,
        value: item,
        label: item,
      }));
    },
    async getConfiguration() {
      this.loading.getConfiguration = true;
      this.error.getConfiguration = "";
      const taskAction = "get-configuration";
      const eventId = this.getUuid();
      this.core.$root.$once(
        `${taskAction}-aborted-${eventId}`,
        this.getConfigurationAborted
      );
      this.core.$root.$once(
        `${taskAction}-completed-${eventId}`,
        this.getConfigurationCompleted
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
        this.error.getConfiguration = this.getErrorMessage(err);
        this.loading.getConfiguration = false;
      }
    },
    getConfigurationAborted(taskResult, taskContext) {
      console.error(`${taskContext.action} aborted`, taskResult);
      this.error.getConfiguration = this.$t("error.generic_error");
      this.loading.getConfiguration = false;
    },
    getConfigurationCompleted(taskContext, taskResult) {
      const c = taskResult.output;
      this.oidcProviders = c.oidc_providers || [];
      this.userDomains = c.user_domains || [];
      this.natsModules = c.nats_modules || [];
      this.s3Modules = c.s3_modules || [];
      this.oidcClientSecretSet = c.oidc_client_secret_set;
      this.oidcClientSecret = "";
      this.form = {
        retention_hours: String(c.retention_hours),
        heap_mb: String(c.heap_mb),
        ui_enabled: c.ui_enabled,
        ui_host: c.ui_host,
        ui_http2https: c.ui_http2https,
        ui_lets_encrypt: c.ui_lets_encrypt,
        oidc_provider: c.oidc_provider,
        oidc_domain: c.oidc_domain,
        oidc_issuer: c.oidc_issuer,
        oidc_client_id: c.oidc_client_id,
        oidc_allowed_groups: (c.oidc_allowed_groups || []).join(", "),
        bridge: {
          enabled: c.bridge.enabled,
          nats_module: c.bridge.nats_module,
          subjects: (c.bridge.subjects || []).join(", "),
          stream: c.bridge.stream,
          topic: c.bridge.topic,
          partitions: String(c.bridge.partitions),
          retention_hours: String(c.bridge.retention_hours),
        },
        archive: {
          enabled: c.archive.enabled,
          s3_module: c.archive.s3_module,
          bucket: c.archive.bucket,
          topics: (c.archive.topics || []).join(", "),
          batch_count: String(c.archive.batch_count),
          batch_period_minutes: String(c.archive.batch_period_minutes),
        },
      };
      this.loading.getConfiguration = false;
    },
    requireField(value, key) {
      if (!value) {
        this.error[key] = "common.required";
        return false;
      }
      return true;
    },
    validateConfigureModule() {
      this.clearErrors(this);
      const f = this.form;
      const checks = [];
      if (!(Number(f.retention_hours) >= 1)) {
        this.error.retention_hours = "settings.invalid_number";
        checks.push("retention_hours");
      }
      if (!(Number(f.heap_mb) >= 256)) {
        this.error.heap_mb = "settings.heap_mb_invalid";
        checks.push("heap_mb");
      }
      if (f.ui_enabled) {
        if (!this.requireField(f.ui_host, "ui_host")) checks.push("ui_host");
        if (!this.requireField(f.oidc_provider, "oidc_provider"))
          checks.push("oidc_provider");
        if (f.oidc_provider === "manual") {
          if (!this.requireField(f.oidc_issuer, "oidc_issuer"))
            checks.push("oidc_issuer");
          if (!this.requireField(f.oidc_client_id, "oidc_client_id"))
            checks.push("oidc_client_id");
          if (
            !this.oidcClientSecretSet &&
            !this.requireField(this.oidcClientSecret, "oidc_client_secret")
          )
            checks.push("oidc_client_secret");
        } else if (
          f.oidc_provider &&
          !this.requireField(f.oidc_domain, "oidc_domain")
        ) {
          checks.push("oidc_domain");
        }
      }
      if (f.bridge.enabled) {
        if (!this.requireField(f.bridge.nats_module, "bridge_nats_module"))
          checks.push("bridge_nats_module");
        if (!this.requireField(f.bridge.subjects, "bridge_subjects"))
          checks.push("bridge_subjects");
        if (!this.requireField(f.bridge.topic, "bridge_topic"))
          checks.push("bridge_topic");
      }
      if (f.archive.enabled) {
        if (!this.requireField(f.archive.s3_module, "archive_s3_module"))
          checks.push("archive_s3_module");
        if (!this.requireField(f.archive.bucket, "archive_bucket"))
          checks.push("archive_bucket");
        if (!this.requireField(f.archive.topics, "archive_topics"))
          checks.push("archive_topics");
      }
      if (checks.length) {
        this.focusElement(checks[0]);
        return false;
      }
      return true;
    },
    configureModuleValidationFailed(validationErrors) {
      this.loading.configureModule = false;
      for (const validationError of validationErrors) {
        const param = validationError.parameter;
        const message = "settings." + validationError.error;
        if (param in this.error) {
          this.error[param] = message;
        } else {
          this.error.configureModule = this.$t(message);
        }
      }
    },
    async configureModule() {
      if (!this.validateConfigureModule()) {
        return;
      }
      this.loading.configureModule = true;
      const taskAction = "configure-module";
      const eventId = this.getUuid();
      this.core.$root.$once(
        `${taskAction}-aborted-${eventId}`,
        this.configureModuleAborted
      );
      this.core.$root.$once(
        `${taskAction}-validation-failed-${eventId}`,
        this.configureModuleValidationFailed
      );
      this.core.$root.$once(
        `${taskAction}-completed-${eventId}`,
        this.configureModuleCompleted
      );
      const f = this.form;
      const data = {
        retention_hours: Number(f.retention_hours),
        heap_mb: Number(f.heap_mb),
        ui_enabled: f.ui_enabled,
        ui_host: f.ui_host,
        ui_http2https: f.ui_http2https,
        ui_lets_encrypt: f.ui_lets_encrypt,
        oidc_provider: f.oidc_provider || "",
        oidc_domain: f.oidc_domain || "",
        oidc_allowed_groups: splitList(f.oidc_allowed_groups),
        bridge: {
          enabled: f.bridge.enabled,
          nats_module: f.bridge.nats_module || "",
          subjects: splitList(f.bridge.subjects),
          stream: f.bridge.stream,
          topic: f.bridge.topic,
          partitions: Number(f.bridge.partitions) || 3,
          retention_hours: Number(f.bridge.retention_hours) || 720,
        },
        archive: {
          enabled: f.archive.enabled,
          s3_module: f.archive.s3_module || "",
          bucket: f.archive.bucket,
          topics: splitList(f.archive.topics),
          batch_count: Number(f.archive.batch_count) || 50000,
          batch_period_minutes: Number(f.archive.batch_period_minutes) || 5,
        },
      };
      if (f.oidc_provider === "manual") {
        data.oidc_issuer = f.oidc_issuer;
        data.oidc_client_id = f.oidc_client_id;
        if (this.oidcClientSecret) {
          data.oidc_client_secret = this.oidcClientSecret;
        }
      }
      const res = await to(
        this.createModuleTaskForApp(this.instanceName, {
          action: taskAction,
          data,
          extra: {
            title: this.$t("settings.instance_configuration", {
              instance: this.instanceName,
            }),
            description: this.$t("settings.configuring"),
            eventId,
          },
        })
      );
      const err = res[0];
      if (err) {
        console.error(`error creating task ${taskAction}`, err);
        this.error.configureModule = this.getErrorMessage(err);
        this.loading.configureModule = false;
      }
    },
    configureModuleAborted(taskResult, taskContext) {
      console.error(`${taskContext.action} aborted`, taskResult);
      this.error.configureModule = this.$t("error.generic_error");
      this.loading.configureModule = false;
    },
    configureModuleCompleted() {
      this.loading.configureModule = false;
      this.getConfiguration();
    },
  },
};
</script>

<style scoped lang="scss">
@import "../styles/carbon-utils";
.mg-bottom {
  margin-bottom: $spacing-06;
}

.mg-top {
  margin-top: $spacing-07;
}

.maxwidth {
  max-width: 38rem;
}

.description {
  max-width: 38rem;
  margin-bottom: $spacing-05;
  color: $text-02;
}
</style>
