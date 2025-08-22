"""
Custom exceptions for Lead Recycling DAG operations.
Provides detailed error context for better debugging and monitoring.
"""


class LeadRecyclingError(Exception):
    """Base exception for lead recycling operations"""
    
    def __init__(self, message, task_id=None, error_details=None, original_exception=None):
        super().__init__(message)
        self.task_id = task_id
        self.error_details = error_details or {}
        self.original_exception = original_exception


class HubSpotAPIError(LeadRecyclingError):
    """Exception for HubSpot API related errors"""
    pass


class DataProcessingError(LeadRecyclingError):
    """Exception for data processing errors"""
    pass


class CompanyAssignmentError(LeadRecyclingError):
    """Exception for company assignment errors"""
    pass


class OwnerRetrievalError(LeadRecyclingError):
    """Exception for owner retrieval errors"""
    pass