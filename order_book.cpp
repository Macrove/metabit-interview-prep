#include <cstdint>
#include <iostream>
#include <list>
#include <map>
#include <optional>
#include <unordered_map>

using OrderId = uint64_t;
using Price   = int64_t;   // Fixed-point ticks (e.g., price * 10000), never double
using Qty     = uint64_t;

using OrderID = uint64_t;

enum class Side : uint8_t { Buy, Sell };
std::ostream& operator<<(std::ostream& os, Side side){
    os << ((side == Side::Buy)  ? "buy" : "sell");
    return os;
}

enum class Update : uint8_t {Add, Modify, Delete};
std::ostream& operator<<(std::ostream& os, Update update){
    if(update == Update::Add) return os << "add"; 
    if(update == Update::Modify) return os << "modify"; 
    return os << "delete"; 
}

struct ExchangeOrder{
    constexpr ExchangeOrder(OrderID id_, Side side_, Update update_, Price price_, Qty qty_) noexcept 
    : id(id_)
    , price(price_)
    , qty(qty_)
    , side(side_)
    , update(update_)
    {}

    OrderID id;
    Price price;
    Qty qty;
    Side side;
    Update update;
    friend std::ostream& operator<<(std::ostream& os, const ExchangeOrder& order) {
        os << "id:" << order.id << ' ';
        os << "price:" << order.price << ' ';
        os << "qty:" << order.qty << ' ';
        os << "side:" << order.side << ' ';
        os << "update:" << order.update << ' ';
        return os;
    }
};

struct Order{
    Order(Price price_, Qty qty_) : price(price_), qty(qty_) {}
    Price price{0};
    Qty qty{0};
};

struct LevelQuote {
    Price price{0};
    Qty qty{0};
    uint32_t order_count{0};
};


struct BBO {
    std::optional<LevelQuote> best_bid;
    std::optional<LevelQuote> best_ask;
};

enum class Status{
    SUCCESS,
    ADD_DUPLICATE_ID,
    MODIFY_ORDER_NOT_FOUND,
    MODIFY_LEVEL_NOT_FOUND,
    DELETE_ORDER_NOT_FOUND,
    DELETE_LEVEL_NOT_FOUND,
    DELETE_INVALID_BOOK,
    MODIFY_INVALID_MODIFY_UPD
};


//examples
// {orderid, side, update, prc, qty, }
// {1,Buy,add,100,10} -> {100,10,1},{}
// {1,Buy,add,100,10},{2,Buy,add,100,20} {3,Sell,add,101,20} -> {100,30,2},{101,20,1}
// {1,Buy,Delete,0,0},{1,Buy,Modify,100,10} {1,Sell,101,20} -> {100,10,1},{101,20,1}
//
// state
//NOTE: maps from prc to levelquote - m_bids, m_asks, hash map - id->order iter, orders.
//
//invariant
//NOTE: every order in hash map must have a valid iter to it's order in bids/asks map. qty>0 always. 
//
class L2OrderBook{
public:
    BBO get_bbo(){
        BBO res;
        if(m_bids.size()){
            auto it = m_bids.begin();
            res.best_bid = it->second.lvl_agg;
        }
        if(m_asks.size()){
            auto it = m_asks.begin();
            res.best_ask = it->second.lvl_agg;
        }
        return res;
    }
    Status handleExchangeOrder(const ExchangeOrder& ex_order){
        if(ex_order.side == Side::Buy){
            if(ex_order.update == Update::Add){
                return handleAddOrder(ex_order, m_bids);
            }
            if(ex_order.update == Update::Modify){
                return handleModifyOrder(ex_order, m_bids);
            }
            return handleDeleteOrder(ex_order, m_bids);
        }
        if(ex_order.update == Update::Add){
            return handleAddOrder(ex_order, m_asks);
        }
        if(ex_order.update == Update::Modify){
            return handleModifyOrder(ex_order, m_asks);
        }
        return handleDeleteOrder(ex_order, m_asks);
    }
private:

    struct BidLevelInfo{
        LevelQuote lvl_agg;
        std::list<Order> orders;
        bool operator>(const BidLevelInfo& rhs){
            return lvl_agg.price > rhs.lvl_agg.price;
        }
    };

    struct AskLevelInfo{
        LevelQuote lvl_agg;
        std::list<Order> orders;
        bool operator>(const BidLevelInfo& rhs){
            return lvl_agg.price < rhs.lvl_agg.price;
        }
    };

    template<typename T>
    Status handleAddOrder(const ExchangeOrder& ex_order, T& book){
        auto& linfo = book[ex_order.price];
        LevelQuote& lagg = linfo.lvl_agg;
        lagg.price = ex_order.price;
        lagg.qty += ex_order.qty;
        lagg.order_count += 1;
        linfo.orders.emplace_back(ex_order.price, ex_order.qty);
        auto it = std::prev(linfo.orders.end());
        auto [iter, inserted] = orderid2order.try_emplace(ex_order.id, it);
        return inserted==true ? Status::SUCCESS : Status::ADD_DUPLICATE_ID;
    }
    template<typename T>
    // assuming that modify can only reduce the order qty, any price change will require a delete + add. that's how it's done in b3.
    Status handleModifyOrder(const ExchangeOrder& ex_order, T& book){
        auto order_it = orderid2order.find(ex_order.id);
        if(order_it == orderid2order.end()) return Status::MODIFY_ORDER_NOT_FOUND;

        auto it = book.find(order_it->second->price);
        if(it == book.end()) return Status::MODIFY_LEVEL_NOT_FOUND;


        auto& linfo = it->second;
        LevelQuote& lagg = linfo.lvl_agg;
        auto& order = order_it->second;

        if(order->qty <= ex_order.qty) return Status::MODIFY_INVALID_MODIFY_UPD;
        auto diff = order->qty - ex_order.qty;
        
        lagg.qty -= diff;
        order->qty = ex_order.qty;
        return Status::SUCCESS;
    }
    template<typename T>
    Status handleDeleteOrder(const ExchangeOrder& ex_order, T& book){
        auto order_it = orderid2order.find(ex_order.id);
        if(order_it == orderid2order.end()) return Status::DELETE_ORDER_NOT_FOUND;
        auto& order = *(order_it->second);

        auto it = book.find(order.price);
        if(it == book.end()) return Status::DELETE_LEVEL_NOT_FOUND;
        auto& linfo = it->second;
        LevelQuote& lagg = linfo.lvl_agg;
        
        lagg.qty -= order.qty;
        lagg.order_count -= 1;
        if((lagg.order_count == 0 && lagg.qty != 0) || (lagg.order_count != 0 && lagg.qty == 0)) return Status::DELETE_INVALID_BOOK;
        if(lagg.order_count == 0){
            book.erase(it);
        }
        orderid2order.erase(order_it);
        return Status::SUCCESS;
    }

    std::map<Price, BidLevelInfo, std::greater<>> m_bids;
    std::map<Price, AskLevelInfo, std::greater<>> m_asks;
    std::unordered_map<OrderID, std::list<Order>::iterator> orderid2order;
};


void print(const BBO bbo){
    if(auto& bb = bbo.best_bid){
        std::cout << "Bid:" << bb->price << "," << bb->qty << "," << bb->order_count << '\n';
    }
    if(auto& ba = bbo.best_ask){
        std::cout << "Ask:" << ba->price << "," << ba->qty << "," << ba->order_count << '\n';
    }

}
void sendOrder(const ExchangeOrder& ex_order, L2OrderBook& book){
    switch(book.handleExchangeOrder(ex_order)){
        case Status::SUCCESS:
            std::cout << "SUCCESS" << ' ';
            break;
        case Status::ADD_DUPLICATE_ID:
            std::cout << "ADD_DUPLICATE_ID" << ' ';
            break;
        case Status::MODIFY_ORDER_NOT_FOUND:
            std::cout << "MODIFY_ORDER_NOT_FOUND" << ' ';
            break;
        case Status::MODIFY_LEVEL_NOT_FOUND:
            std::cout << "MODIFY_LEVEL_NOT_FOUND" << ' ';
            break;
        case Status::DELETE_LEVEL_NOT_FOUND:
            std::cout << "DELETE_LEVEL_NOT_FOUND" << ' ';
            break;
        case Status::DELETE_ORDER_NOT_FOUND:
            std::cout << "DELETE_ORDER_NOT_FOUND" << ' ';
            break;
        case Status::DELETE_INVALID_BOOK:
            std::cout << "DELETE_INVALID_BOOK" << ' ';
            break;
        default:
            std::cout << "INVALID STATUS" << ' ';
    }
    std::cout << ex_order << '\n';
}
int main(){
    auto book = L2OrderBook();
    sendOrder({1, Side::Buy, Update::Add, 100, 10},book);
    print(book.get_bbo());
    sendOrder({2, Side::Buy, Update::Add, 100, 20},book);
    print(book.get_bbo());
    sendOrder({3, Side::Sell, Update::Add, 101, 20},book);
    print(book.get_bbo());
    sendOrder({1, Side::Buy, Update::Delete, 0, 0},book);
    print(book.get_bbo());
    sendOrder({2, Side::Buy, Update::Modify, 100, 10},book);
    sendOrder({4, Side::Sell, Update::Add, 101, 20},book);
    print(book.get_bbo());

}
