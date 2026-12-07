package inventory

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5/pgxpool"
	inventoryv1 "github.com/sankevichsima-lab/order-tracker/api/proto/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	inventoryv1.UnimplementedInventoryServiceServer
	pool *pgxpool.Pool
	repo *Repository
}

func NewServer(pool *pgxpool.Pool, repo *Repository) *Server {
	return &Server{
		pool: pool,
		repo: repo,
	}
}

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
			ProductId: item.ProductId, // сверь с полем в ReserveInput
			Quantity:  item.Quantity,
		})
	}

	err = s.repo.ReleaseItems(ctx, tx, res)
	if err != nil {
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
