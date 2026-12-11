# Copyright 2021 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

require "helper"
require "google/cloud/spanner/admin/instance"
require "google/cloud/spanner/admin/instance/v1/instance_admin"
require "gapic/common"
require "gapic/grpc"

class Google::Cloud::Spanner::AdminInstanceClientConstructionMinitest < Minitest::Test
  include SpannerUniverseDomainTestHelpers

  def setup
    reset_spanner_configs!
  end

  def teardown
    reset_spanner_configs!
  end

  def test_instance_admin
    emulator_host = "localhost:4567"
    emulator_check = ->(name) { (name == "SPANNER_EMULATOR_HOST") ? emulator_host : nil }

    # Clear all environment variables, except SPANNER_EMULATOR_HOST
    recorded = ENV.stub :[], emulator_check do
      capture_grpc_channels do
        client = Google::Cloud::Spanner::Admin::Instance.instance_admin project_id: "1234"
        assert_kind_of Google::Cloud::Spanner::Admin::Instance::V1::InstanceAdmin::Client, client
        assert_equal emulator_host, client.configure.endpoint
      end
    end

    assert_grpc_channels recorded, count: 2, host: emulator_host, insecure: true, check_user_agent: true
  end

  def test_mismatched_custom_universe_credentials_with_default_gdu
    custom_creds = build_sa_creds CUSTOM_UNIVERSE_DOMAIN, project_id: "1234"

    recorded = ENV.stub :[], nil do
      capture_grpc_channels do
        assert_raises Gapic::UniverseDomainMismatch do
          Google::Cloud::Spanner::Admin::Instance.instance_admin project_id: "1234", credentials: custom_creds
        end
      end
    end

    assert_empty recorded
  end

  def test_mismatched_gdu_credentials_with_env_universe_domain
    gdu_creds = build_sa_creds "googleapis.com", project_id: "1234"
    env_stub = ->(name) { name == "GOOGLE_CLOUD_UNIVERSE_DOMAIN" ? CUSTOM_UNIVERSE_DOMAIN : nil }

    recorded = ENV.stub :[], env_stub do
      capture_grpc_channels do
        assert_raises Gapic::UniverseDomainMismatch do
          Google::Cloud::Spanner::Admin::Instance.instance_admin project_id: "1234", credentials: gdu_creds
        end
      end
    end

    assert_empty recorded
  end

  def test_mismatched_gdu_credentials_with_configured_universe_domain
    gdu_creds = build_sa_creds "googleapis.com", project_id: "1234"
    Google::Cloud::Spanner::Admin::Instance.configure do |config|
      config.universe_domain = CUSTOM_UNIVERSE_DOMAIN
    end

    recorded = ENV.stub :[], nil do
      capture_grpc_channels do
        assert_raises Gapic::UniverseDomainMismatch do
          Google::Cloud::Spanner::Admin::Instance.instance_admin project_id: "1234", credentials: gdu_creds
        end
      end
    end

    assert_empty recorded
  end

  def test_veneer_configured_universe_domain_overrides_gapic_client_configure
    gdu_creds = build_sa_creds "googleapis.com", project_id: "1234"
    Google::Cloud::Spanner::Admin::Instance::V1::InstanceAdmin::Client.configure do |config|
      config.universe_domain = "googleapis.com"
    end
    Google::Cloud::Spanner::Admin::Instance.configure do |config|
      config.universe_domain = CUSTOM_UNIVERSE_DOMAIN
    end

    recorded = ENV.stub :[], nil do
      capture_grpc_channels do
        assert_raises Gapic::UniverseDomainMismatch do
          Google::Cloud::Spanner::Admin::Instance.instance_admin project_id: "1234", credentials: gdu_creds
        end
      end
    end

    assert_empty recorded
  end

  def test_mismatched_gdu_credentials_with_explicit_universe_domain
    gdu_creds = build_sa_creds "googleapis.com", project_id: "1234"

    recorded = ENV.stub :[], nil do
      capture_grpc_channels do
        assert_raises Gapic::UniverseDomainMismatch do
          Google::Cloud::Spanner::Admin::Instance.instance_admin(
            project_id: "1234", credentials: gdu_creds, universe_domain: CUSTOM_UNIVERSE_DOMAIN
          )
        end
      end
    end

    assert_empty recorded
  end

  def test_mismatched_custom_universe_credentials_with_explicit_endpoint
    custom_creds = build_sa_creds CUSTOM_UNIVERSE_DOMAIN, project_id: "1234"

    recorded = ENV.stub :[], nil do
      capture_grpc_channels do
        assert_raises Gapic::UniverseDomainMismatch do
          Google::Cloud::Spanner::Admin::Instance.instance_admin(
            project_id: "1234", credentials: custom_creds, endpoint: "custom.#{CUSTOM_UNIVERSE_DOMAIN}:443"
          )
        end
      end
    end

    assert_empty recorded
  end

  def test_matching_custom_universe_credentials_default_endpoint
    custom_creds = build_sa_creds CUSTOM_UNIVERSE_DOMAIN, project_id: "1234"

    recorded = ENV.stub :[], nil do
      capture_grpc_channels do
        client = Google::Cloud::Spanner::Admin::Instance.instance_admin(
          project_id: "1234", credentials: custom_creds, universe_domain: CUSTOM_UNIVERSE_DOMAIN
        )
        assert_equal CUSTOM_UNIVERSE_DOMAIN, client.universe_domain
      end
    end

    assert_grpc_channels recorded, count: 2, host: "spanner.#{CUSTOM_UNIVERSE_DOMAIN}"
  end

  def test_matching_credentials_with_env_universe_domain
    custom_creds = build_sa_creds CUSTOM_UNIVERSE_DOMAIN, project_id: "1234"
    env_stub = ->(name) { name == "GOOGLE_CLOUD_UNIVERSE_DOMAIN" ? CUSTOM_UNIVERSE_DOMAIN : nil }

    recorded = ENV.stub :[], env_stub do
      capture_grpc_channels do
        client = Google::Cloud::Spanner::Admin::Instance.instance_admin project_id: "1234", credentials: custom_creds
        assert_equal CUSTOM_UNIVERSE_DOMAIN, client.universe_domain
      end
    end

    assert_grpc_channels recorded, count: 2, host: "spanner.#{CUSTOM_UNIVERSE_DOMAIN}"
  end

  def test_mismatched_credentials_do_not_mutate_global_quota_project
    custom_creds = build_sa_creds CUSTOM_UNIVERSE_DOMAIN, project_id: "1234", quota_project_id: "other-quota-project"

    recorded = ENV.stub :[], nil do
      capture_grpc_channels do
        assert_raises Gapic::UniverseDomainMismatch do
          Google::Cloud::Spanner::Admin::Instance.instance_admin project_id: "1234", credentials: custom_creds
        end
      end
    end

    assert_empty recorded
    assert_nil Google::Cloud::Spanner::Admin::Instance.configure.quota_project
  end

  def test_matching_custom_universe_credentials_custom_endpoint
    custom_creds = build_sa_creds CUSTOM_UNIVERSE_DOMAIN, project_id: "1234"
    custom_endpoint = "custom.#{CUSTOM_UNIVERSE_DOMAIN}:443"

    recorded = ENV.stub :[], nil do
      capture_grpc_channels do
        client = Google::Cloud::Spanner::Admin::Instance.instance_admin(
          project_id: "1234", credentials: custom_creds, universe_domain: CUSTOM_UNIVERSE_DOMAIN, endpoint: custom_endpoint
        )
        assert_equal CUSTOM_UNIVERSE_DOMAIN, client.universe_domain
        assert_equal custom_endpoint, client.configure.endpoint
      end
    end

    assert_grpc_channels recorded, count: 2, host: custom_endpoint
  end

  def test_gapic_client_configure_endpoint_used_when_veneer_omits_endpoint
    gdu_creds = build_sa_creds "googleapis.com", project_id: "1234"
    gapic_endpoint = "gapic-level.googleapis.com"
    Google::Cloud::Spanner::Admin::Instance::V1::InstanceAdmin::Client.configure do |config|
      config.endpoint = gapic_endpoint
    end

    recorded = ENV.stub :[], nil do
      capture_grpc_channels do
        Google::Cloud::Spanner::Admin::Instance.instance_admin project_id: "1234", credentials: gdu_creds
      end
    end

    assert_grpc_channels recorded, count: 2, host: gapic_endpoint
  end

  def test_gce_credentials_skips_universe_domain_check_without_mds_call
    gce_creds = build_gce_creds project_id: "1234"
    assert_equal true, gce_creds.disable_universe_domain_check

    recorded = ENV.stub :[], nil do
      capture_grpc_channels do
        client = Google::Cloud::Spanner::Admin::Instance.instance_admin(
          project_id: "1234", credentials: gce_creds, universe_domain: CUSTOM_UNIVERSE_DOMAIN
        )
        assert_equal CUSTOM_UNIVERSE_DOMAIN, client.universe_domain
      end
    end

    assert_grpc_channels recorded, count: 2, host: "spanner.#{CUSTOM_UNIVERSE_DOMAIN}"
  end

  def test_external_account_credentials_matching_and_mismatched
    ext_creds = build_external_account_creds CUSTOM_UNIVERSE_DOMAIN, project_id: "1234"

    recorded = ENV.stub :[], nil do
      capture_grpc_channels do |calls|
        assert_raises Gapic::UniverseDomainMismatch do
          Google::Cloud::Spanner::Admin::Instance.instance_admin project_id: "1234", credentials: ext_creds
        end
        assert_empty calls

        client = Google::Cloud::Spanner::Admin::Instance.instance_admin(
          project_id: "1234", credentials: ext_creds, universe_domain: CUSTOM_UNIVERSE_DOMAIN
        )
        assert_equal CUSTOM_UNIVERSE_DOMAIN, client.universe_domain
      end
    end

    assert_grpc_channels recorded, count: 2, host: "spanner.#{CUSTOM_UNIVERSE_DOMAIN}"
  end

  def test_emulator_with_env_universe_domain
    emulator_host = "localhost:4567"
    env_stub = lambda do |name|
      case name
      when "SPANNER_EMULATOR_HOST" then emulator_host
      when "GOOGLE_CLOUD_UNIVERSE_DOMAIN" then CUSTOM_UNIVERSE_DOMAIN
      end
    end

    recorded = ENV.stub :[], env_stub do
      capture_grpc_channels do
        client = Google::Cloud::Spanner::Admin::Instance.instance_admin project_id: "1234"
        assert_equal emulator_host, client.configure.endpoint
      end
    end

    assert_grpc_channels recorded, count: 2, host: emulator_host, insecure: true
  end
end