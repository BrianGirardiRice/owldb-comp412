package schema_validator

// TODO: Are we allowed to import this
import (
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/jsondata"
)

type jsonValidatorVisitor struct {
}

// Process JSON Map by iterating through map, calling Accept, and aggregating
// whether the result is valid.
func (v jsonValidatorVisitor) Map(m map[string]jsondata.JSONValue) (bool, error) {
	// TODO: Are we checking just the values, or do we want to check whether the fields are
	//  allowed to be here?

	// Iterate through all items in map
	for _, val := range m {
		res, err := jsondata.Accept(val, v)
		if err != nil {
			return false, err
		}
		// If even one item is invalid, return false early
		if !res {
			return false, nil
		}
	}
	// All items were valid? Return true
	return true, nil
}

// Process JSON slice by iterating through slice, calling Accept and aggregating
// whether the result is valid.
func (v jsonValidatorVisitor) Slice(s []jsondata.JSONValue) (bool, error) {
	// TODO: Are we checking just the values, or do we want to check whether the fields are
	//  allowed to be here?

	for _, val := range s {
		res, err := jsondata.Accept(val, v)
		if err != nil {
			return false, err
		}
		// If even one item is invalid, return false early
		if !res {
			return false, nil
		}
	}
	// All items were valid? Return true
	return true, nil
}

func (v jsonValidatorVisitor) Bool(b bool) (bool, error) {
	//TODO implement me
	panic("implement me")
}

func (v jsonValidatorVisitor) Float64(f float64) (bool, error) {
	//TODO implement me
	panic("implement me")
}

func (v jsonValidatorVisitor) String(s string) (bool, error) {
	//TODO implement me
	panic("implement me")
}

func (v jsonValidatorVisitor) Null() (bool, error) {
	//TODO implement me
	panic("implement me")
}

func New() jsonValidatorVisitor {
	return jsonValidatorVisitor{}
}
