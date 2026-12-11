# Copyright 2022 Google LLC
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
require "google/cloud/spanner/admin/database"
require "google/cloud/spanner/admin/instance"

describe Google::Cloud::Spanner::Service, :mock_spanner  do
  let(:instance_id) { "my-instance-id" }
  let(:database_id) { "my-database-id" }
  let(:session_id) { "session123" }
  let(:default_options) { ::Gapic::CallOptions.new metadata: { "google-cloud-resource-prefix" => database_path(instance_id, database_id) } }
  let(:session_grpc) { Google::Cloud::Spanner::V1::Session.new name: session_path(instance_id, database_id, session_id) }
  let(:basic_service) { Google::Cloud::Spanner::Service.new "test_project", :this_channel_is_insecure }
  let(:expected_call_opts) {
    metadata = {
      "google-cloud-resource-prefix" => session_id
    }
    Gapic::CallOptions.new metadata: metadata
  }

  describe ".new" do
    it "sets quota_project with given value" do
      expected_quota_project = "test_quota_project"
      service = Google::Cloud::Spanner::Service.new(
        "test_project", :this_channel_is_insecure, quota_project: expected_quota_project
      )
      assert_equal expected_quota_project, service.quota_project
    end

    it "sets quota_project from credentials if not given from config" do 
      expected_quota_project = "test_quota_project"
      service = Google::Cloud::Spanner::Service.new(
        "test_project", OpenStruct.new(quota_project_id: expected_quota_project)
      )
      assert_equal expected_quota_project, service.quota_project
    end

    it "uses the default universe domain" do
      assert_equal "googleapis.com", basic_service.universe_domain
      assert_equal "spanner.googleapis.com", basic_service.host
    end

    it "sets a custom universe domain" do
      service = Google::Cloud::Spanner::Service.new "test_project", :this_channel_is_insecure, universe_domain: "myuniverse.com"
      assert_equal "myuniverse.com", service.universe_domain
      assert_equal "spanner.myuniverse.com", service.host
    end
  end

  describe ".create_session" do
    it "creates session with given database role" do
      mock = Minitest::Mock.new
      session = Google::Cloud::Spanner::V1::Session.new labels: nil, creator_role: "test_role"
      mock.expect :create_session, session_grpc, [{ database: database_path(instance_id, database_id), session: session }, default_options]
      service = Google::Cloud::Spanner::Service.new(
          "test_project", OpenStruct.new(client: OpenStruct.new(updater_proc: Proc.new{""}))
      )
      service.mocked_service = mock  
      service.create_session database_path(instance_id, database_id), database_role: "test_role"
      mock.verify
    end
  end

  describe ".batch_create_sessions" do
    it "batch creates session with given database role" do
      mock = Minitest::Mock.new
      session = Google::Cloud::Spanner::V1::Session.new labels: nil, creator_role: "test_role"
      mock.expect :batch_create_sessions, OpenStruct.new(session: Array.new(10) { session_grpc }), [{database: database_path(instance_id, database_id), session_count: 10, session_template: session }, default_options]
      service = Google::Cloud::Spanner::Service.new(
          "test_project", OpenStruct.new(client: OpenStruct.new(updater_proc: Proc.new{""}))
      )
      service.mocked_service = mock  
      service.batch_create_sessions database_path(instance_id, database_id), 10, database_role: "test_role"
      mock.verify
    end
  end

  describe "#begin_transaction" do
    it "sets the exclude_txn_from_change_streams field" do
      mocked_service = Minitest::Mock.new
      expected_request = {
        session: session_id,
        options: Google::Cloud::Spanner::V1::TransactionOptions.new(
          read_write: Google::Cloud::Spanner::V1::TransactionOptions::ReadWrite.new,
          exclude_txn_from_change_streams: true
        ),
        request_options: nil,
        mutation_key: nil
      }
      expected_result = Object.new
      mocked_service.expect :begin_transaction, expected_result, [expected_request, expected_call_opts]
      basic_service.mocked_service = mocked_service
      result = basic_service.begin_transaction session_id, exclude_txn_from_change_streams: true
      mocked_service.verify
      assert_equal expected_result, result
    end
  end

  describe "#commit" do
    it "sets the exclude_txn_from_change_streams field" do
      mocked_service = Minitest::Mock.new
      expected_request = {
        session: session_id,
        transaction_id: nil,
        single_use_transaction: Google::Cloud::Spanner::V1::TransactionOptions.new(
          read_write: Google::Cloud::Spanner::V1::TransactionOptions::ReadWrite.new,
          exclude_txn_from_change_streams: true
        ),
        mutations: [],
        request_options: nil,
        precommit_token: nil,
      }
      expected_result = Object.new
      mocked_service.expect :commit, expected_result, [expected_request, expected_call_opts]
      basic_service.mocked_service = mocked_service
      result = basic_service.commit session_id, [], exclude_txn_from_change_streams: true
      mocked_service.verify
      assert_equal expected_result, result
    end

    it "sets the isolation_level field" do
      mocked_service = Minitest::Mock.new
      expected_request = {
        session: session_id,
        transaction_id: nil,
        single_use_transaction: Google::Cloud::Spanner::V1::TransactionOptions.new(
          read_write: Google::Cloud::Spanner::V1::TransactionOptions::ReadWrite.new,
          isolation_level: Google::Cloud::Spanner::V1::TransactionOptions::IsolationLevel::SERIALIZABLE
        ),
        mutations: [],
        request_options: nil,
        precommit_token: nil,
      }
      expected_result = Object.new
      mocked_service.expect :commit, expected_result, [expected_request, expected_call_opts]
      basic_service.mocked_service = mocked_service
      result = basic_service.commit session_id, [], isolation_level: Google::Cloud::Spanner::V1::TransactionOptions::IsolationLevel::SERIALIZABLE
      mocked_service.verify
      assert_equal expected_result, result
    end
  end

  describe "#create_pdml" do
    it "sets the exclude_txn_from_change_streams field" do
      mocked_service = Minitest::Mock.new
      expected_request = {
        session: session_id,
        options: Google::Cloud::Spanner::V1::TransactionOptions.new(
          partitioned_dml: Google::Cloud::Spanner::V1::TransactionOptions::PartitionedDml.new,
          exclude_txn_from_change_streams: true
        ),
        mutation_key: nil
      }
      expected_result = Object.new
      mocked_service.expect :begin_transaction, expected_result, [expected_request, expected_call_opts]
      basic_service.mocked_service = mocked_service
      result = basic_service.create_pdml session_id, exclude_txn_from_change_streams: true
      mocked_service.verify
      assert_equal expected_result, result
    end
  end

  describe "universe_domain parity" do
    include SpannerUniverseDomainTestHelpers

    let(:custom_domain) { SpannerUniverseDomainTestHelpers::CUSTOM_UNIVERSE_DOMAIN }
    let(:client_channels) { { service: 1, instances: 2, databases: 2 } }

    before do
      reset_spanner_configs!
    end

    after do
      reset_spanner_configs!
    end

    it "raises Gapic::UniverseDomainMismatch for custom universe credentials with default GDU client and creates zero channels" do
      custom_creds = build_sa_creds custom_domain, project_id: "test_project"

      recorded = ENV.stub :[], nil do
        capture_grpc_channels do
          service = Google::Cloud::Spanner::Service.new "test_project", custom_creds
          client_channels.each_key do |client_method|
            assert_raises Gapic::UniverseDomainMismatch do
              service.public_send client_method
            end
          end
        end
      end

      assert_empty recorded
    end

    it "raises Gapic::UniverseDomainMismatch for GDU credentials with explicit universe_domain and creates zero channels" do
      gdu_creds = build_sa_creds "googleapis.com", project_id: "test_project"

      recorded = ENV.stub :[], nil do
        capture_grpc_channels do
          service = Google::Cloud::Spanner::Service.new "test_project", gdu_creds, universe_domain: custom_domain
          client_channels.each_key do |client_method|
            assert_raises Gapic::UniverseDomainMismatch do
              service.public_send client_method
            end
          end
        end
      end

      assert_empty recorded
    end

    it "raises Gapic::UniverseDomainMismatch for GDU credentials with ENV GOOGLE_CLOUD_UNIVERSE_DOMAIN and creates zero channels" do
      gdu_creds = build_sa_creds "googleapis.com", project_id: "test_project"
      env_stub = ->(name) { name == "GOOGLE_CLOUD_UNIVERSE_DOMAIN" ? custom_domain : nil }

      recorded = ENV.stub :[], env_stub do
        capture_grpc_channels do
          service = Google::Cloud::Spanner::Service.new "test_project", gdu_creds
          client_channels.each_key do |client_method|
            assert_raises Gapic::UniverseDomainMismatch do
              service.public_send client_method
            end
          end
        end
      end

      assert_empty recorded
    end

    it "raises Gapic::UniverseDomainMismatch for custom universe credentials with custom host override and no matching universe_domain" do
      custom_creds = build_sa_creds custom_domain, project_id: "test_project"

      recorded = ENV.stub :[], nil do
        capture_grpc_channels do
          service = Google::Cloud::Spanner::Service.new "test_project", custom_creds, host: "custom.#{custom_domain}:443"
          client_channels.each_key do |client_method|
            assert_raises Gapic::UniverseDomainMismatch do
              service.public_send client_method
            end
          end
        end
      end

      assert_empty recorded
    end

    it "raises Gapic::UniverseDomainMismatch when credentials are mutated to mismatched universe before lazy client creation" do
      gdu_creds = build_sa_creds "googleapis.com", project_id: "test_project"
      custom_creds = build_sa_creds custom_domain, project_id: "test_project"

      recorded = ENV.stub :[], nil do
        capture_grpc_channels do
          service = Google::Cloud::Spanner::Service.new "test_project", gdu_creds
          service.credentials = custom_creds
          client_channels.each_key do |client_method|
            assert_raises Gapic::UniverseDomainMismatch do
              service.public_send client_method
            end
          end
        end
      end

      assert_empty recorded
    end

    it "succeeds for matching custom universe credentials with default template host" do
      custom_creds = build_sa_creds custom_domain, project_id: "test_project"

      ENV.stub :[], nil do
        capture_grpc_channels do |recorded|
          service = Google::Cloud::Spanner::Service.new "test_project", custom_creds, universe_domain: custom_domain
          client_channels.each do |client_method, expected_count|
            recorded.clear
            client = service.public_send client_method
            assert_equal custom_domain, client.universe_domain
            assert_grpc_channels recorded,
                                 count: expected_count,
                                 host: "spanner.#{custom_domain}",
                                 check_user_agent: true
          end
        end
      end
    end

    it "succeeds for matching credentials with ENV GOOGLE_CLOUD_UNIVERSE_DOMAIN" do
      custom_creds = build_sa_creds custom_domain, project_id: "test_project"
      env_stub = ->(name) { name == "GOOGLE_CLOUD_UNIVERSE_DOMAIN" ? custom_domain : nil }

      ENV.stub :[], env_stub do
        capture_grpc_channels do |recorded|
          service = Google::Cloud::Spanner::Service.new "test_project", custom_creds
          client_channels.each do |client_method, expected_count|
            recorded.clear
            client = service.public_send client_method
            assert_equal custom_domain, client.universe_domain
            assert_grpc_channels recorded, count: expected_count, host: "spanner.#{custom_domain}"
          end
        end
      end
    end

    it "succeeds for matching custom universe credentials with custom host override" do
      custom_creds = build_sa_creds custom_domain, project_id: "test_project"
      custom_host = "custom.#{custom_domain}:443"

      ENV.stub :[], nil do
        capture_grpc_channels do |recorded|
          service = Google::Cloud::Spanner::Service.new(
            "test_project", custom_creds, host: custom_host, universe_domain: custom_domain
          )
          client_channels.each do |client_method, expected_count|
            recorded.clear
            client = service.public_send client_method
            assert_equal custom_domain, client.universe_domain
            assert_grpc_channels recorded, count: expected_count, host: custom_host
          end
        end
      end
    end

    it "succeeds for GCECredentials with disable_universe_domain_check without invoking MDS fetch_access_token!" do
      gce_creds = build_gce_creds project_id: "test_project"
      assert_equal true, gce_creds.disable_universe_domain_check

      ENV.stub :[], nil do
        capture_grpc_channels do |recorded|
          service = Google::Cloud::Spanner::Service.new "test_project", gce_creds, universe_domain: custom_domain
          client_channels.each do |client_method, expected_count|
            recorded.clear
            client = service.public_send client_method
            assert_equal custom_domain, client.universe_domain
            assert_grpc_channels recorded, count: expected_count, host: "spanner.#{custom_domain}"
          end
        end
      end
    end

    it "enforces parity for ExternalAccount credentials wrapped in Spanner::Credentials" do
      ext_creds = build_external_account_creds custom_domain, project_id: "test_project"

      ENV.stub :[], nil do
        capture_grpc_channels do |recorded|
          mismatched = Google::Cloud::Spanner::Service.new "test_project", ext_creds
          client_channels.each_key do |client_method|
            assert_raises Gapic::UniverseDomainMismatch do
              mismatched.public_send client_method
            end
          end
          assert_empty recorded

          matched = Google::Cloud::Spanner::Service.new "test_project", ext_creds, universe_domain: custom_domain
          client_channels.each do |client_method, expected_count|
            recorded.clear
            client = matched.public_send client_method
            assert_equal custom_domain, client.universe_domain
            assert_grpc_channels recorded, count: expected_count, host: "spanner.#{custom_domain}"
          end
        end
      end
    end

    it "succeeds for emulator :this_channel_is_insecure when GOOGLE_CLOUD_UNIVERSE_DOMAIN is set" do
      emulator_host = "localhost:4567"
      env_stub = ->(name) { name == "GOOGLE_CLOUD_UNIVERSE_DOMAIN" ? custom_domain : nil }

      ENV.stub :[], env_stub do
        capture_grpc_channels do |recorded|
          service = Google::Cloud::Spanner::Service.new "test_project", :this_channel_is_insecure, host: emulator_host
          client_channels.each do |client_method, expected_count|
            recorded.clear
            service.public_send client_method
            assert_grpc_channels recorded, count: expected_count, host: emulator_host, insecure: true
          end
        end
      end
    end

    it "preserves service.host when parent configure.endpoint is set after initialization" do
      gdu_creds = build_sa_creds "googleapis.com", project_id: "test_project"

      ENV.stub :[], nil do
        capture_grpc_channels do |recorded|
          service = Google::Cloud::Spanner::Service.new "test_project", gdu_creds
          Google::Cloud::Spanner.configure.endpoint = "other-spanner.example.com"
          Google::Cloud::Spanner::Admin::Database.configure.endpoint = "other-db.example.com"
          Google::Cloud::Spanner::Admin::Instance.configure.endpoint = "other-inst.example.com"

          client_channels.each do |client_method, expected_count|
            recorded.clear
            service.public_send client_method
            assert_grpc_channels recorded, count: expected_count, host: "spanner.googleapis.com"
          end
        end
      end
    end
  end
end
