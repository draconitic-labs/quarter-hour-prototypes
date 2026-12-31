#pragma once

#include "oracle/engine.hpp"
#include "oracle/event.hpp"

#include <algorithm>
#include <cstdint>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <string_view>

namespace oracle {

struct OrderRecord {
    std::string client_order_id;
    std::string exchange_order_id;
    std::string ticker;
    std::string transition_group;
    std::string thesis_id;
    Side side{Side::Yes};
    Action action{Action::Buy};
    double requested_quantity{0.0};
    double filled_quantity{0.0};
    double average_fill_price{0.0};
    double limit_price{0.0};
    std::string status{"unknown"};
    std::uint64_t updated_ns{0};
    std::string last_source;
};

class OrderLedger {
public:
    Event apply(const Event& event) {
        const std::string kind = event.get("kind");
        bool recognized = false;
        std::string anomaly;

        if (kind == "position_snapshot" || kind == "portfolio_position") {
            inventory_.set_snapshot(event);
            recognized = true;
        } else if (kind == "order_rendered" || kind == "order_submitted" || kind == "order_ack" ||
                   kind == "order_update" || kind == "order_rejected" || kind == "order_canceled" ||
                   kind == "order_cancelled" || kind == "order_expired" || kind == "order_terminal") {
            recognized = apply_order_witness(event, anomaly);
        } else if (kind == "fill") {
            recognized = apply_fill(event, anomaly);
        } else if (kind == "bridge_retry" || kind == "bridge_error") {
            recognized = true;
            if (kind == "bridge_error") anomaly = event.get("error", "bridge_error");
        }

        if (!anomaly.empty()) {
            ++anomaly_count_;
            last_anomaly_ = anomaly;
        }
        ++audit_sequence_;
        Event audit;
        audit.fields = {
            {"kind", "lifecycle_audit"},
            {"seq", std::to_string(audit_sequence_)},
            {"recv_ns", event.get("recv_ns", std::to_string(wall_now_ns()))},
            {"input_kind", kind},
            {"recognized", recognized ? "true" : "false"},
            {"order_count", std::to_string(orders_.size())},
            {"anomaly_count", std::to_string(anomaly_count_)},
            {"yes_qty", format_double(inventory_.yes_qty)},
            {"no_qty", format_double(inventory_.no_qty)},
            {"cash", format_double(inventory_.cash)},
            {"realized_pnl", format_double(inventory_.realized_pnl)},
        };
        if (!anomaly.empty()) audit.fields["anomaly"] = anomaly;
        const std::string client_id = event.get("client_order_id");
        if (!client_id.empty()) audit.fields["client_order_id"] = client_id;
        return audit;
    }

    const std::map<std::string, OrderRecord>& orders() const { return orders_; }
    const Inventory& inventory() const { return inventory_; }
    std::uint64_t anomaly_count() const { return anomaly_count_; }
    const std::string& last_anomaly() const { return last_anomaly_; }

    std::string snapshot_tsv() const {
        std::ostringstream output;
        output << "client_order_id\texchange_order_id\tticker\ttransition_group\tthesis_id\tside\t"
                  "action\trequested_quantity\tfilled_quantity\taverage_fill_price\tlimit_price\t"
                  "status\tupdated_ns\tlast_source\n";
        for (const auto& [id, order] : orders_) {
            output << id << '\t' << order.exchange_order_id << '\t' << order.ticker << '\t'
                   << order.transition_group << '\t' << order.thesis_id << '\t'
                   << side_name(order.side) << '\t' << action_name(order.action) << '\t'
                   << format_double(order.requested_quantity) << '\t'
                   << format_double(order.filled_quantity) << '\t'
                   << format_double(order.average_fill_price) << '\t'
                   << format_double(order.limit_price) << '\t' << order.status << '\t'
                   << order.updated_ns << '\t' << order.last_source << '\n';
        }
        return output.str();
    }

private:
    static bool terminal_status(std::string_view status) {
        return status == "filled" || status == "rejected" || status == "canceled" ||
               status == "cancelled" || status == "expired" || status == "failed";
    }

    bool apply_order_witness(const Event& event, std::string& anomaly) {
        const std::string client_id = event.get("client_order_id");
        if (client_id.empty()) {
            anomaly = "order witness missing client_order_id";
            return false;
        }
        auto [iterator, inserted] = orders_.try_emplace(client_id);
        OrderRecord& order = iterator->second;
        if (inserted) order.client_order_id = client_id;

        const auto side = parse_side(event.get("side"));
        const auto action = parse_action(event.get("action"));
        if (side) order.side = *side;
        if (action) order.action = *action;
        if (event.has("ticker")) order.ticker = event.get("ticker");
        if (event.has("exchange_order_id")) order.exchange_order_id = event.get("exchange_order_id");
        if (event.has("transition_group")) order.transition_group = event.get("transition_group");
        if (event.has("thesis_id")) order.thesis_id = event.get("thesis_id");
        if (event.has("quantity")) order.requested_quantity = std::max(0.0, event.number("quantity"));
        if (event.has("requested_quantity")) {
            order.requested_quantity = std::max(0.0, event.number("requested_quantity"));
        }
        if (event.has("reference_price")) order.limit_price = event.number("reference_price");
        if (event.has("limit_price")) order.limit_price = event.number("limit_price");

        std::string status = event.get("status");
        if (status.empty()) {
            const std::string kind = event.get("kind");
            if (kind == "order_rendered") status = "rendered";
            else if (kind == "order_submitted") status = "submitted";
            else if (kind == "order_ack") status = "acknowledged";
            else if (kind == "order_rejected") status = "rejected";
            else if (kind == "order_canceled" || kind == "order_cancelled") status = "canceled";
            else if (kind == "order_expired") status = "expired";
        }
        if (!status.empty()) {
            if (terminal_status(order.status) && status != order.status) {
                anomaly = "terminal order status changed from " + order.status + " to " + status;
            }
            order.status = status;
        }
        order.updated_ns = event.uinteger("recv_ns", wall_now_ns());
        order.last_source = event.get("source", event.get("mux_source", event.get("kind")));
        return true;
    }

    bool apply_fill(const Event& event, std::string& anomaly) {
        const std::string fill_id = event.get("fill_id");
        if (!fill_id.empty() && !seen_fill_ids_.insert(fill_id).second) return true;
        const std::string client_id = event.get("client_order_id");
        if (client_id.empty()) {
            anomaly = "fill missing client_order_id";
            return false;
        }
        auto [iterator, inserted] = orders_.try_emplace(client_id);
        OrderRecord& order = iterator->second;
        if (inserted) order.client_order_id = client_id;
        const auto side = parse_side(event.get("side"));
        const auto action = parse_action(event.get("action"));
        if (side) order.side = *side;
        if (action) order.action = *action;

        double delta = event.number("fill_quantity", event.number("quantity", 0.0));
        if (event.has("cumulative_filled")) {
            delta = std::max(0.0, event.number("cumulative_filled") - order.filled_quantity);
        }
        const double price = event.number("fill_price", event.number("price", 0.0));
        const double fee = event.number("fee", 0.0);
        if (!(delta > 0.0) || !(price > 0.0)) {
            anomaly = "fill has invalid quantity or price";
            return false;
        }
        const double new_total = order.filled_quantity + delta;
        order.average_fill_price = new_total > 0.0
            ? (order.average_fill_price * order.filled_quantity + price * delta) / new_total
            : 0.0;
        order.filled_quantity = new_total;
        if (order.requested_quantity > 0.0 && order.filled_quantity > order.requested_quantity + 1e-9) {
            anomaly = "cumulative fill exceeds requested quantity";
        }
        inventory_.apply_fill(order.side, order.action, delta, price, fee);
        order.status = event.get("status", order.requested_quantity > 0.0 &&
            order.filled_quantity + 1e-9 >= order.requested_quantity ? "filled" : "partially_filled");
        order.updated_ns = event.uinteger("recv_ns", wall_now_ns());
        order.last_source = event.get("source", event.get("mux_source", "fill"));
        if (event.has("exchange_order_id")) order.exchange_order_id = event.get("exchange_order_id");
        return true;
    }

    std::map<std::string, OrderRecord> orders_;
    std::set<std::string> seen_fill_ids_;
    Inventory inventory_;
    std::uint64_t audit_sequence_{0};
    std::uint64_t anomaly_count_{0};
    std::string last_anomaly_;
};

}  // namespace oracle
