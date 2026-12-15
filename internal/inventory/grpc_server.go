package inventory

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	inventoryv1 "github.com/sankevichsima-lab/order-tracker/api/proto/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server implements the gRPC InventoryService backed by PostgreSQL transactions.
// Server реализует gRPC-сервис InventoryService поверх транзакций PostgreSQL.
type Server struct {
	inventoryv1.UnimplementedInventoryServiceServer
	pool *pgxpool.Pool
	repo *Repository
}

// NewServer creates an inventory gRPC server with the given PostgreSQL pool and repository.
// NewServer создает gRPC-сервер склада с переданным пулом PostgreSQL и репозиторием.
func NewServer(pool *pgxpool.Pool, repo *Repository) *Server {
	return &Server{
		pool: pool,
		repo: repo,
	}
}

// CheckAndReserve validates and atomically reserves requested product quantities inside a transaction.
// CheckAndReserve валидирует и атомарно резервирует запрошенные остатки товаров в рамках транзакции.
func (s *Server) CheckAndReserve(ctx context.Context, req *inventoryv1.CheckAndReserveRequest) (*inventoryv1.CheckAndReserveResponse, error) {
	if req == nil || len(req.Items) == 0 {
		return nil, status.Errorf(codes.InvalidArgument, "items must not be empty")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "begin tx: %v", err)
	}
	defer tx.Rollback(ctx)

	res := make([]ReserveInput, 0, len(req.Items))
	for _, item := range req.Items {
		res = append(res, ReserveInput{
			ProductId: item.ProductId,
			Quantity:  item.Quantity,
		})
	}

	items, err := s.repo.ReservedItems(ctx, tx, res)
	if err != nil {
		// Map domain inventory errors to standard gRPC status codes.
		// Маппим доменные ошибки склада в стандартные gRPC-коды статуса.
		switch {
		case errors.Is(err, ErrInvalidQuantity):
			return nil, status.Errorf(codes.InvalidArgument, "invalid quantity: %v", err)
		case errors.Is(err, ErrProductNotFound):
			return nil, status.Errorf(codes.NotFound, "product not found: %v", err)
		case errors.Is(err, ErrInsufficientStock):
			return nil, status.Errorf(codes.FailedPrecondition, "insufficient stock: %v", err)
		default:
			return nil, status.Errorf(codes.Internal, "reserve items: %v", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, status.Errorf(codes.Internal, "commit transaction: %v", err)
	}

	respItems := make([]*inventoryv1.ReservedItemDetail, 0, len(items))
	for _, it := range items {
		respItems = append(respItems, &inventoryv1.ReservedItemDetail{
			ProductId:  it.ProductID,
			Quantity:   it.Quantity,
			PriceCents: it.PriceCents,
		})
	}

	return &inventoryv1.CheckAndReserveResponse{
		Reserved: true,
		Items:    respItems,
	}, nil
}

// ReleaseReservation atomically releases previously reserved product quantities inside a transaction.
// ReleaseReservation атомарно снимает резерв с ранее зарезервированных товаров в рамках транзакции.
func (s *Server) ReleaseReservation(ctx context.Context, req *inventoryv1.ReleaseReservationRequest) (*inventoryv1.ReleaseReservationResponse, error) {
	if req == nil || len(req.Items) == 0 {
		return nil, status.Errorf(codes.InvalidArgument, "items must not be empty")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "begin tx: %v", err)
	}
	defer tx.Rollback(ctx)

	res := make([]ReserveInput, 0, len(req.Items))
	for _, item := range req.Items {
		res = append(res, ReserveInput{
			ProductId: item.ProductId,
			Quantity:  item.Quantity,
		})
	}

	err = s.repo.ReleaseItems(ctx, tx, res)
	if err != nil {
		// Map domain release errors to gRPC codes so callers can distinguish bad input vs state conflicts.
		// Маппим доменные ошибки снятия резерва в gRPC-коды, чтобы отличать невалидный ввод от конфликта состояния.
		switch {
		case errors.Is(err, ErrInvalidQuantity):
			return nil, status.Errorf(codes.InvalidArgument, "invalid quantity: %v", err)
		case errors.Is(err, ErrProductNotFound):
			return nil, status.Errorf(codes.NotFound, "product not found: %v", err)
		case errors.Is(err, ErrInsufficientReserve):
			return nil, status.Errorf(codes.FailedPrecondition, "insufficient reserve: %v", err)
		default:
			return nil, status.Errorf(codes.Internal, "release items: %v", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, status.Errorf(codes.Internal, "commit transaction: %v", err)
	}

	return &inventoryv1.ReleaseReservationResponse{
		Released: true,
	}, nil
}
