package models

type ProcessingStats struct {
	TotalRecords     int64
	ProcessedRecords int64
	FailedRecords    int64
}

func (s *ProcessingStats) Add(
	other ProcessingStats,
) {

	s.TotalRecords += other.TotalRecords
	s.ProcessedRecords += other.ProcessedRecords
	s.FailedRecords += other.FailedRecords
}
